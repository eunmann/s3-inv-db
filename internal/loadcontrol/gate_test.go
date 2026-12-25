package loadcontrol_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/budget"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/loadcontrol"
	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

var errBuildOnPurpose = errors.New("build err on purpose")

var errBuildFailed = errors.New("build failed")

func newTestGate(capBytes, headroom uint64) (*loadcontrol.Gate, *inventory.Catalog, *budget.Tracker) {
	mgr := inventory.NewCatalog(nil)
	tracker := budget.New(capBytes, headroom, mgr.LoadedBytes)
	planner := budget.NewPlanner(tracker, inventory.Policies{})

	return loadcontrol.New(mgr, tracker, planner), mgr, tracker
}

func TestGate_Load_RefusesWhenEstimateOverBudget(t *testing.T) {
	gate, mgr, _ := newTestGate(100, 0)
	id := inventory.ID("src/inv/runA")
	if err := mgr.Register(t.Context(), id, "n", "p"); err != nil {
		t.Fatal(err)
	}
	build := func(_ context.Context, _ inventory.Info) (string, error) {
		t.Fatal("build must not run when budget refuses")

		return "", nil
	}
	err := gate.Load(t.Context(), id, build, inventory.GatedLoadOptions{EstimateBytes: 500, Pin: true})
	if _, ok := errors.AsType[*loadcontrol.BudgetRefusedError](err); !ok {
		t.Errorf("expected BudgetRefusedError, got %v", err)
	}
}

func TestGate_Load_ForceBypassesRefusal(t *testing.T) {
	gate, mgr, _ := newTestGate(100, 0)
	id := inventory.ID("src/inv/runA")
	if err := mgr.Register(t.Context(), id, "n", "p"); err != nil {
		t.Fatal(err)
	}
	called := false
	build := func(_ context.Context, _ inventory.Info) (string, error) {
		called = true

		return "", errBuildOnPurpose
	}
	_ = gate.Load(t.Context(), id, build, inventory.GatedLoadOptions{EstimateBytes: 500, Force: true, Pin: true})
	if !called {
		t.Error("force should let the build attempt run despite budget refusal")
	}
}

// TestGate_Load_RefusalCarriesPlan ensures the budget refusal carries
// the planner's verdict so the UI can surface the reason. End-to-end
// eviction is exercised in the planner tests (real Loaded state with
// IndexBytes requires a real index, which is overkill for this layer).
func TestGate_Load_RefusalCarriesPlan(t *testing.T) {
	gate, mgr, _ := newTestGate(100, 0)
	id := inventory.ID("src/inv/runA")
	if err := mgr.Register(t.Context(), id, "n", "p"); err != nil {
		t.Fatal(err)
	}
	err := gate.Load(t.Context(), id, nil, inventory.GatedLoadOptions{EstimateBytes: 9999, Pin: false})
	var refused *loadcontrol.BudgetRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("expected BudgetRefusedError, got %v", err)
	}
	if refused.Plan.EstimateBytes != 9999 {
		t.Errorf("plan estimate = %d, want 9999", refused.Plan.EstimateBytes)
	}
	if refused.Plan.Fits() {
		t.Error("plan should not fit when estimate exceeds cap")
	}
}

// buildIndexDir builds a tiny real index the catalog can open.
func buildIndexDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "index")
	agg := extsort.NewAggregator(2, 0)
	agg.AddObject("a/x", 1, tiers.Standard)
	agg.AddObject("b/y", 1, tiers.Standard)
	rows := agg.Drain()
	extsort.SortPrefixRows(rows)
	b, err := extsort.NewIndexBuilder(dir, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := b.SetPresentTiers(agg.PresentTiers()); err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if err := b.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Finalize(); err != nil {
		t.Fatal(err)
	}

	return dir
}

// Retention eviction must free disk: the evicted run's cache is deleted
// (it used to stay on disk, outside the budget), and "used" follows the
// catalog without any bookkeeping in the gate.
func TestGate_Load_RetentionEvictionRemovesCache(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	tracker := budget.New(1<<30, 0, mgr.LoadedBytes)
	var removed []inventory.ID
	mgr.SetIndexRemover(func(id inventory.ID) error {
		removed = append(removed, id)

		return nil
	})
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{}))
	dir := buildIndexDir(t)
	build := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	runs := []inventory.ID{"src/inv/2026-01-01T00-00Z", "src/inv/2026-01-02T00-00Z", "src/inv/2026-01-03T00-00Z"}
	for _, id := range runs {
		if err := mgr.Register(ctx, id, "n", ""); err != nil {
			t.Fatal(err)
		}
		if err := gate.Load(ctx, id, build, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
			t.Fatalf("load %s: %v", id, err)
		}
	}

	if len(removed) != 1 || removed[0] != runs[0] {
		t.Fatalf("removed caches = %v, want only the oldest run %s", removed, runs[0])
	}
	if info, _ := mgr.Get(runs[0]); info.State != inventory.StateNotLoaded {
		t.Errorf("oldest run state = %s, want not_loaded", info.State)
	}
	info, _ := mgr.Get(runs[2])
	if got, want := tracker.Used(), 2*info.IndexBytes; got != want || want == 0 {
		t.Errorf("Used = %d, want %d (two loaded runs)", got, want)
	}
	if got, want := mgr.LoadedBytes(map[inventory.ID]bool{runs[2]: true}), info.IndexBytes; got != want {
		t.Errorf("LoadedBytes without the newest = %d, want %d", got, want)
	}
}

// A failed build leaves the run past retention loaded, with its cache:
// retention evictions wait for a successful load.
func TestGate_Load_FailedBuildKeepsRetentionVictim(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	tracker := budget.New(1<<30, 0, mgr.LoadedBytes)
	var removed []inventory.ID
	mgr.SetIndexRemover(func(id inventory.ID) error {
		removed = append(removed, id)

		return nil
	})
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{}))
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	fail := func(context.Context, inventory.Info) (string, error) { return "", errBuildFailed }
	runs := []inventory.ID{"src/inv/2026-01-01T00-00Z", "src/inv/2026-01-02T00-00Z", "src/inv/2026-01-03T00-00Z"}
	for _, id := range runs {
		if err := mgr.Register(ctx, id, "n", ""); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range runs[:2] {
		if err := gate.Load(ctx, id, ok, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
			t.Fatalf("load %s: %v", id, err)
		}
	}
	if err := gate.Load(ctx, runs[2], fail, inventory.GatedLoadOptions{EstimateBytes: 1}); err == nil {
		t.Fatal("failing build reported success")
	}
	if len(removed) != 0 {
		t.Errorf("removed caches = %v, want none after a failed build", removed)
	}
	for _, id := range runs[:2] {
		if info, _ := mgr.Get(id); info.State != inventory.StateLoaded {
			t.Errorf("%s state = %s, want loaded", id, info.State)
		}
	}
}

// A pinned load of an older run retires nothing: pinned runs don't count
// toward retention, and the auto-loader would rebuild a retired run.
func TestGate_Load_PinnedLoadDoesNotRetire(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	tracker := budget.New(1<<30, 0, mgr.LoadedBytes)
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{}))
	dir := buildIndexDir(t)
	build := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	runs := []inventory.ID{"src/inv/2026-01-01T00-00Z", "src/inv/2026-01-02T00-00Z", "src/inv/2025-12-31T00-00Z"}
	for _, id := range runs {
		if err := mgr.Register(ctx, id, "n", ""); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range runs[:2] {
		if err := gate.Load(ctx, id, build, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
			t.Fatalf("load %s: %v", id, err)
		}
	}
	if err := gate.Load(ctx, runs[2], build, inventory.GatedLoadOptions{EstimateBytes: 1, Pin: true}); err != nil {
		t.Fatalf("pinned load: %v", err)
	}
	for _, id := range runs {
		if info, _ := mgr.Get(id); info.State != inventory.StateLoaded {
			t.Errorf("%s state = %s, want loaded", id, info.State)
		}
	}
}

// A run pinned while a newer run builds is not retired after the build:
// pinned runs are never auto-evicted.
func TestGate_Load_PinnedDuringBuildSkipsRetirement(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	tracker := budget.New(1<<30, 0, mgr.LoadedBytes)
	var removed []inventory.ID
	mgr.SetIndexRemover(func(id inventory.ID) error {
		removed = append(removed, id)

		return nil
	})
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{}))
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	runs := []inventory.ID{"src/inv/2026-01-01T00-00Z", "src/inv/2026-01-02T00-00Z", "src/inv/2026-01-03T00-00Z"}
	for _, id := range runs {
		if err := mgr.Register(ctx, id, "n", ""); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range runs[:2] {
		if err := gate.Load(ctx, id, ok, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
			t.Fatalf("load %s: %v", id, err)
		}
	}
	pinOldest := func(ctx context.Context, _ inventory.Info) (string, error) {
		if err := reloadByHand(ctx, mgr, runs[0], dir); err != nil {
			return "", err
		}
		removed = nil

		return dir, nil
	}
	if err := gate.Load(ctx, runs[2], pinOldest, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
		t.Fatalf("load %s: %v", runs[2], err)
	}
	if len(removed) != 0 {
		t.Errorf("removed caches = %v, want none: the oldest run was pinned during the build", removed)
	}
	for _, id := range runs {
		if info, _ := mgr.Get(id); info.State != inventory.StateLoaded {
			t.Errorf("%s state = %s, want loaded", id, info.State)
		}
	}
}

// A load that needs disk while another load's build is in flight evicts
// the run that build retires once it finishes, not another
// configuration's run worth keeping.
func TestGate_Load_ConcurrentLoadEvictsRetiringRunFirst(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }

	z1 := inventory.ID("z/inv/2026-01-01T00-00Z")
	x1 := inventory.ID("x/inv/2026-01-01T00-00Z")
	x2 := inventory.ID("x/inv/2026-01-02T00-00Z")
	x3 := inventory.ID("x/inv/2026-01-03T00-00Z")
	y1 := inventory.ID("y/inv/2026-01-01T00-00Z")
	for _, id := range []inventory.ID{z1, x1, x2, x3, y1} {
		if err := mgr.Register(ctx, id, "n", ""); err != nil {
			t.Fatal(err)
		}
	}
	// Load z1, x1 and x2 without a budget to learn the index size.
	setup := budget.New(0, 0, mgr.LoadedBytes)
	setupGate := loadcontrol.New(mgr, setup, budget.NewPlanner(setup, inventory.Policies{}))
	for _, id := range []inventory.ID{z1, x1, x2} {
		if err := setupGate.Load(ctx, id, ok, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
			t.Fatalf("load %s: %v", id, err)
		}
	}
	info, _ := mgr.Get(z1)
	size := info.IndexBytes

	// Room for one more index: x3 fits and retires x1 after its build;
	// y1, admitted while x3 builds, must evict one run.
	tracker := budget.New(4*size, 0, mgr.LoadedBytes)
	var removed []inventory.ID
	var removedMu sync.Mutex
	mgr.SetIndexRemover(func(id inventory.ID) error {
		removedMu.Lock()
		defer removedMu.Unlock()
		removed = append(removed, id)

		return nil
	})
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{}))
	building := make(chan struct{})
	finish := make(chan struct{})
	slow := func(context.Context, inventory.Info) (string, error) {
		close(building)
		<-finish

		return dir, nil
	}
	x3Err := make(chan error, 1)
	go func() {
		x3Err <- gate.Load(ctx, x3, slow, inventory.GatedLoadOptions{EstimateBytes: size})
	}()
	<-building
	y1Err := gate.Load(ctx, y1, ok, inventory.GatedLoadOptions{EstimateBytes: size})
	close(finish)
	if err := <-x3Err; err != nil {
		t.Fatalf("load %s: %v", x3, err)
	}
	if y1Err != nil {
		t.Fatalf("load %s: %v", y1, y1Err)
	}

	if got, _ := mgr.Get(z1); got.State != inventory.StateLoaded {
		t.Errorf("%s state = %s, want loaded: it isn't past retention", z1, got.State)
	}
	if got, _ := mgr.Get(x1); got.State != inventory.StateNotLoaded {
		t.Errorf("%s state = %s, want not_loaded", x1, got.State)
	}
	if len(removed) != 1 || removed[0] != x1 {
		t.Errorf("removed caches = %v, want only %s", removed, x1)
	}
}

// EvictForBudget checks the pin in the same critical section as the
// unload: a pinned run is refused and stays loaded; an unpinned one goes.
func TestCatalog_EvictForBudgetRefusesPinned(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	tracker := budget.New(1<<30, 0, mgr.LoadedBytes)
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{}))
	dir := buildIndexDir(t)
	const id inventory.ID = "src/inv/2026-01-01T00-00Z"
	if err := mgr.Register(ctx, id, "n", ""); err != nil {
		t.Fatal(err)
	}
	if err := gate.Load(ctx, id, func(context.Context, inventory.Info) (string, error) { return dir, nil },
		inventory.GatedLoadOptions{EstimateBytes: 1, Pin: true}); err != nil {
		t.Fatal(err)
	}
	if err := mgr.EvictForBudget(ctx, id); !errors.Is(err, inventory.ErrPinned) {
		t.Fatalf("EvictForBudget(pinned) = %v, want ErrPinned", err)
	}
	if info, _ := mgr.Get(id); info.State != inventory.StateLoaded {
		t.Fatalf("pinned run state = %s, want loaded", info.State)
	}
	if err := mgr.Unload(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := mgr.AutoLoad(ctx, id, func(context.Context, inventory.Info) (string, error) { return dir, nil }); err != nil {
		t.Fatal(err)
	}
	if err := mgr.EvictForBudget(ctx, id); err != nil {
		t.Fatalf("EvictForBudget(unpinned) = %v", err)
	}
	if info, _ := mgr.Get(id); info.State != inventory.StateNotLoaded {
		t.Errorf("unpinned run state = %s, want not_loaded", info.State)
	}
}

// reloadByHand unloads id and loads it by hand, which pins it.
func reloadByHand(ctx context.Context, mgr *inventory.Catalog, id inventory.ID, dir string) error {
	if err := mgr.Unload(ctx, id); err != nil {
		return fmt.Errorf("unload %s: %w", id, err)
	}
	if err := mgr.LoadWith(ctx, id, func(context.Context, inventory.Info) (string, error) { return dir, nil }); err != nil {
		return fmt.Errorf("reload %s: %w", id, err)
	}

	return nil
}

// holdReaders holds a WithIndex reader on each of ids until the returned
// release is called, so unloading any of them blocks until then.
func holdReaders(t *testing.T, mgr *inventory.Catalog, ids ...inventory.ID) func() {
	t.Helper()
	done := make(chan struct{})
	var wg sync.WaitGroup
	for _, id := range ids {
		held := make(chan struct{})
		wg.Go(func() {
			err := mgr.WithIndex(id, func(*indexread.Index) error {
				close(held)
				<-done

				return nil
			})
			if err != nil {
				t.Errorf("hold reader on %s: %v", id, err)
				close(held)
			}
		})
		<-held
	}

	return func() {
		close(done)
		wg.Wait()
	}
}

// awaitFirstUnloaded returns which of ids leaves the loaded state first.
func awaitFirstUnloaded(t *testing.T, mgr *inventory.Catalog, ids ...inventory.ID) inventory.ID {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range ids {
			if info, _ := mgr.Get(id); info.State != inventory.StateLoaded {
				return id
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("none of %v was unloaded", ids)

	return ""
}

// pinSecondVictim starts load, waits until its first eviction of ids is
// blocked on a reader, reloads the other run by hand, then lets the load
// finish. It returns the reloaded run and the load's error.
func pinSecondVictim(t *testing.T, mgr *inventory.Catalog, dir string, load func() error, ids [2]inventory.ID) (inventory.ID, error) {
	t.Helper()
	release := map[inventory.ID]func(){ids[0]: holdReaders(t, mgr, ids[0]), ids[1]: holdReaders(t, mgr, ids[1])}
	loadErr := make(chan error, 1)
	go func() { loadErr <- load() }()
	first := awaitFirstUnloaded(t, mgr, ids[0], ids[1])
	pinned := ids[0]
	if first == pinned {
		pinned = ids[1]
	}
	release[pinned]()
	if err := reloadByHand(t.Context(), mgr, pinned, dir); err != nil {
		t.Error(err)
	}
	release[first]()

	return pinned, <-loadErr
}

// A run the user pins while the load that would replace it builds stays
// loaded; with nothing else to evict, the new index is retracted.
func TestGate_Load_PinnedDuringManualBuildIsKept(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	a1, c1 := inventory.ID("a/inv/2026-01-01T00-00Z"), inventory.ID("c/inv/2026-01-01T00-00Z")
	gate, _, size := budgetedRuns(t, mgr, ok, 0, []inventory.ID{a1}, c1)
	err := gate.Load(t.Context(), c1, func(ctx context.Context, _ inventory.Info) (string, error) {
		return dir, reloadByHand(ctx, mgr, a1, dir)
	}, inventory.GatedLoadOptions{EstimateBytes: size, Pin: true})
	if _, refused := errors.AsType[*loadcontrol.BudgetRefusedError](err); !refused {
		t.Errorf("load %s = %v, want BudgetRefusedError", c1, err)
	}
	for id, want := range map[inventory.ID]inventory.State{a1: inventory.StateLoaded, c1: inventory.StateNotLoaded} {
		if got, _ := mgr.Get(id); got.State != want {
			t.Errorf("%s state = %s, want %s", id, got.State, want)
		}
	}
}

// A run the user pins after the gate planned to retire it stays loaded
// with its cache once the load succeeds.
func TestGate_Load_PinnedAfterPlanningSkipsRetirement(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	runs := []inventory.ID{"src/inv/2026-01-01T00-00Z", "src/inv/2026-01-02T00-00Z", "src/inv/2026-01-03T00-00Z"}
	for _, id := range runs {
		if err := mgr.Register(ctx, id, "n", ""); err != nil {
			t.Fatal(err)
		}
	}
	// Two runs loaded with no budget, so neither is retired yet.
	setup := budget.New(0, 0, mgr.LoadedBytes)
	setupGate := loadcontrol.New(mgr, setup, budget.NewPlanner(setup, inventory.Policies{}))
	for _, id := range runs[:2] {
		if err := setupGate.Load(ctx, id, ok, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
			t.Fatalf("load %s: %v", id, err)
		}
	}

	// Retention 1: loading runs[2] retires both older runs after its build.
	tracker := budget.New(1<<30, 0, mgr.LoadedBytes)
	retention := inventory.Policies{Default: inventory.Policy{Keep: 1}}
	var removed []inventory.ID
	mgr.SetIndexRemover(func(id inventory.ID) error {
		removed = append(removed, id)

		return nil
	})
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, retention))
	pinned, err := pinSecondVictim(t, mgr, dir, func() error {
		return gate.Load(ctx, runs[2], ok, inventory.GatedLoadOptions{EstimateBytes: 1})
	}, [2]inventory.ID{runs[0], runs[1]})
	if err != nil {
		t.Fatalf("load %s: %v", runs[2], err)
	}
	if got, _ := mgr.Get(pinned); got.State != inventory.StateLoaded {
		t.Errorf("pinned %s state = %s, want loaded", pinned, got.State)
	}
	slices.Sort(removed)
	if !slices.Equal(removed, runs[:2]) {
		t.Errorf("removed caches = %v, want each once: one by its reload, one retired", removed)
	}
}

// overEstimateGate loads a with no budget, then returns a gate whose cap
// holds one and a half of the test index, so a second index, admitted
// on an estimate of one byte, overshoots the cap once built. It records
// the caches the gate removes.
func overEstimateGate(t *testing.T, mgr *inventory.Catalog, ok inventory.BuildFunc, a, c inventory.ID) (*loadcontrol.Gate, *budget.Tracker, *[]inventory.ID) {
	t.Helper()
	ctx := t.Context()
	for _, id := range []inventory.ID{a, c} {
		if err := mgr.Register(ctx, id, "n", ""); err != nil {
			t.Fatal(err)
		}
	}
	setup := budget.New(0, 0, mgr.LoadedBytes)
	if err := loadcontrol.New(mgr, setup, budget.NewPlanner(setup, inventory.Policies{})).Load(ctx, a, ok, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
		t.Fatalf("load %s: %v", a, err)
	}
	info, _ := mgr.Get(a)
	tracker := budget.New(info.IndexBytes*3/2, 0, mgr.LoadedBytes)
	var removed []inventory.ID

	mgr.SetIndexRemover(func(id inventory.ID) error {
		removed = append(removed, id)

		return nil
	})
	return loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{})), tracker, &removed
}

// A built index bigger than its estimate is settled at its measured
// size: the gate evicts what that leaves over the cap.
func TestGate_Load_EvictsForIndexOverItsEstimate(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	a := inventory.ID("a/inv/2026-01-01T00-00Z")
	c := inventory.ID("c/inv/2026-01-01T00-00Z")
	gate, tracker, removed := overEstimateGate(t, mgr, ok, a, c)

	if err := gate.Load(t.Context(), c, ok, inventory.GatedLoadOptions{EstimateBytes: 1, Pin: true}); err != nil {
		t.Fatalf("load %s: %v", c, err)
	}
	if got, _ := mgr.Get(c); got.State != inventory.StateLoaded {
		t.Errorf("%s state = %s, want loaded", c, got.State)
	}
	if got, _ := mgr.Get(a); got.State != inventory.StateNotLoaded {
		t.Errorf("%s state = %s, want not_loaded: evicted for the index over its estimate", a, got.State)
	}
	if len(*removed) != 1 || (*removed)[0] != a {
		t.Errorf("removed caches = %v, want only %s", *removed, a)
	}
	if over := tracker.Over(); over != 0 {
		t.Errorf("loaded indexes are %d bytes over the cap", over)
	}
}

// Fit foresees what a load by hand is answered: it may unload runs
// auto-load loaded, never those loaded by hand.
func TestGate_Fit(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	a, c := inventory.ID("a/inv/2026-01-01T00-00Z"), inventory.ID("c/inv/2026-01-01T00-00Z")
	gate, tracker, _ := overEstimateGate(t, mgr, ok, a, c)
	size := tracker.Cap()
	for _, tc := range []struct {
		name     string
		estimate uint64
		want     inventory.LoadFit
	}{
		{"room as it is", 1, inventory.LoadFit{NeedBytes: 1, FreeBytes: tracker.Available(), Fits: true}},
		{"room after unloading", size, inventory.LoadFit{NeedBytes: size, FreeBytes: size, Fits: true}},
		{"never", size + 1, inventory.LoadFit{NeedBytes: size + 1, FreeBytes: size}},
	} {
		if got, err := gate.Fit(c, tc.estimate); err != nil || got != tc.want {
			t.Errorf("%s: %+v, %v; want %+v", tc.name, got, err, tc.want)
		}
	}
	if err := reloadByHand(t.Context(), mgr, a, dir); err != nil {
		t.Fatal(err)
	}
	if got, err := gate.Fit(c, size); err != nil || got.Fits || got.FreeBytes != tracker.Available() {
		t.Errorf("a run loaded by hand: %+v, %v; want it kept", got, err)
	}
	if got, _ := mgr.Get(a); got.State != inventory.StateLoaded {
		t.Error("asking unloaded a run")
	}
}

// A built index bigger than its estimate that no eviction makes room
// for is refused and retracted, pinned or not, with its cache, and
// keeps the pin it had before the load; loading it again is refused
// before it builds.
func TestGate_Load_RetractsIndexThatCannotFit(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	a := inventory.ID("a/inv/2026-01-01T00-00Z")
	c := inventory.ID("c/inv/2026-01-01T00-00Z")
	gate, tracker, removed := overEstimateGate(t, mgr, ok, a, c)
	if err := reloadByHand(ctx, mgr, a, dir); err != nil {
		t.Fatal(err)
	}
	*removed = nil

	err := gate.Load(ctx, c, ok, inventory.GatedLoadOptions{EstimateBytes: 1, Pin: true})
	if _, refused := errors.AsType[*loadcontrol.BudgetRefusedError](err); !refused {
		t.Fatalf("load %s = %v, want BudgetRefusedError", c, err)
	}
	got, _ := mgr.Get(c)
	if got.State != inventory.StateNotLoaded {
		t.Errorf("%s state = %s, want not_loaded", c, got.State)
	}
	if got.Pinned {
		t.Errorf("%s is pinned by a load that was refused", c)
	}
	if got, _ := mgr.Get(a); got.State != inventory.StateLoaded {
		t.Errorf("pinned %s state = %s, want loaded", a, got.State)
	}
	if len(*removed) != 1 || (*removed)[0] != c {
		t.Errorf("removed caches = %v, want only %s", *removed, c)
	}
	if over := tracker.Over(); over != 0 {
		t.Errorf("loaded indexes are %d bytes over the cap", over)
	}

	rebuild := func(context.Context, inventory.Info) (string, error) {
		t.Fatal("a run retracted for its size must be refused before it builds again")

		return "", nil
	}
	if fit, err := gate.Fit(c, 1); err != nil || fit.Fits || fit.NeedBytes <= 1 {
		t.Errorf("fit = %+v, %v; want a refusal at the size measured", fit, err)
	}
	err = gate.Load(ctx, c, rebuild, inventory.GatedLoadOptions{EstimateBytes: 1, Pin: true})
	if _, refused := errors.AsType[*loadcontrol.BudgetRefusedError](err); !refused {
		t.Errorf("second load %s = %v, want BudgetRefusedError", c, err)
	}
}

// A manual load through the gate that fails or is cancelled leaves the
// run's pin as it was before the load, so the planner can still evict
// it once it is loaded by other means.
func TestGate_Load_FailedManualLoadKeepsPreLoadPin(t *testing.T) {
	builds := map[string]func(cancel context.CancelFunc) inventory.BuildFunc{
		"build error": func(context.CancelFunc) inventory.BuildFunc {
			return func(context.Context, inventory.Info) (string, error) { return "", errBuildFailed }
		},
		"cancelled": func(cancel context.CancelFunc) inventory.BuildFunc {
			return func(ctx context.Context, _ inventory.Info) (string, error) {
				cancel()

				return "", fmt.Errorf("run pipeline: %w", ctx.Err())
			}
		},
	}
	for name, build := range builds {
		t.Run(name, func(t *testing.T) {
			gate, mgr, _ := newTestGate(1<<30, 0)
			defer mgr.Close()
			id := inventory.ID("src/inv/runA")
			if err := mgr.Register(t.Context(), id, "n", "p"); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if err := gate.Load(ctx, id, build(cancel), inventory.GatedLoadOptions{EstimateBytes: 1, Pin: true}); err == nil {
				t.Fatal("load succeeded, want an error")
			}
			if got, _ := mgr.Get(id); got.Pinned {
				t.Errorf("%s is pinned by a load that failed", id)
			}
		})
	}
}

// An auto-loaded index over its estimate is retracted, not kept at the
// cost of another configuration's newest run.
func TestGate_Load_AutoLoadOverItsEstimateKeepsOthers(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	a := inventory.ID("a/inv/2026-01-01T00-00Z")
	c := inventory.ID("c/inv/2026-01-01T00-00Z")
	gate, _, _ := overEstimateGate(t, mgr, ok, a, c)

	err := gate.Load(t.Context(), c, ok, inventory.GatedLoadOptions{EstimateBytes: 1})
	if _, refused := errors.AsType[*loadcontrol.BudgetRefusedError](err); !refused {
		t.Errorf("load %s = %v, want BudgetRefusedError", c, err)
	}
	if got, _ := mgr.Get(a); got.State != inventory.StateLoaded {
		t.Errorf("%s state = %s, want loaded", a, got.State)
	}
}

// Settled at its measured size, an auto-load still takes another
// configuration's older run.
func TestGate_Load_AutoLoadOverItsEstimateEvictsAnOlderRun(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	older := inventory.ID("a/inv/2026-01-01T00-00Z")
	newest := inventory.ID("a/inv/2026-01-02T00-00Z")
	c := inventory.ID("c/inv/2026-01-01T00-00Z")
	setup := budget.New(0, 0, mgr.LoadedBytes)
	for _, id := range []inventory.ID{older, newest, c} {
		if err := mgr.Register(ctx, id, "n", ""); err != nil {
			t.Fatal(err)
		}
		if id == c {
			continue
		}
		if err := loadcontrol.New(mgr, setup, budget.NewPlanner(setup, inventory.Policies{})).Load(ctx, id, ok, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
			t.Fatalf("load %s: %v", id, err)
		}
	}
	info, _ := mgr.Get(older)
	tracker := budget.New(info.IndexBytes*5/2, 0, mgr.LoadedBytes)
	mgr.SetIndexRemover(func(inventory.ID) error { return nil })

	if err := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{})).Load(ctx, c, ok, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
		t.Fatalf("load %s: %v", c, err)
	}
	for id, want := range map[inventory.ID]inventory.State{older: inventory.StateNotLoaded, newest: inventory.StateLoaded, c: inventory.StateLoaded} {
		if got, _ := mgr.Get(id); got.State != want {
			t.Errorf("%s state = %s, want %s", id, got.State, want)
		}
	}
}

// Two runs arrive at once, newest loaded first: the run they push past
// retention is retired whether their builds overlap or not.
func TestGate_Load_RetiresWhenTheNewestLoadsFirst(t *testing.T) {
	for _, overlap := range []bool{false, true} {
		t.Run(fmt.Sprintf("overlap=%v", overlap), func(t *testing.T) {
			ctx := t.Context()
			mgr := inventory.NewCatalog(nil)
			defer mgr.Close()
			mgr.SetIndexRemover(func(inventory.ID) error { return nil })
			dir := buildIndexDir(t)
			ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
			runs := []inventory.ID{"src/inv/2026-01-01T00-00Z", "src/inv/2026-01-02T00-00Z", "src/inv/2026-01-03T00-00Z"}
			for _, id := range runs {
				if err := mgr.Register(ctx, id, "n", ""); err != nil {
					t.Fatal(err)
				}
			}
			tracker := budget.New(1<<30, 0, mgr.LoadedBytes)
			gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{}))
			load := func(id inventory.ID, build inventory.BuildFunc) {
				t.Helper()
				if err := gate.Load(ctx, id, build, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
					t.Fatalf("load %s: %v", id, err)
				}
			}
			load(runs[0], ok)
			if overlap {
				load(runs[2], func(context.Context, inventory.Info) (string, error) {
					load(runs[1], ok)

					return dir, nil
				})
			} else {
				load(runs[2], ok)
				load(runs[1], ok)
			}
			for id, want := range map[inventory.ID]inventory.State{runs[0]: inventory.StateNotLoaded, runs[1]: inventory.StateLoaded, runs[2]: inventory.StateLoaded} {
				if got, _ := mgr.Get(id); got.State != want {
					t.Errorf("%s state = %s, want %s", id, got.State, want)
				}
			}
		})
	}
}

// While its configuration's newest run builds, an older auto-load takes
// no other configuration's run.
func TestGate_Load_OlderRunDoesNotEvictOthersWhileItsNewestBuilds(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	mgr.SetIndexRemover(func(inventory.ID) error { return nil })
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	a1, a2 := inventory.ID("a/inv/2026-01-01T00-00Z"), inventory.ID("a/inv/2026-01-02T00-00Z")
	b1, b2 := inventory.ID("b/inv/2026-01-01T00-00Z"), inventory.ID("b/inv/2026-01-02T00-00Z")
	for _, id := range []inventory.ID{a1, a2, b1, b2} {
		if err := mgr.Register(ctx, id, "n", ""); err != nil {
			t.Fatal(err)
		}
	}
	setup := budget.New(0, 0, mgr.LoadedBytes)
	setupGate := loadcontrol.New(mgr, setup, budget.NewPlanner(setup, inventory.Policies{}))
	for _, id := range []inventory.ID{a2, a1} {
		if err := setupGate.Load(ctx, id, ok, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
			t.Fatal(err)
		}
	}
	info, _ := mgr.Get(a1)
	opts := inventory.GatedLoadOptions{EstimateBytes: info.IndexBytes}
	tracker := budget.New(3*info.IndexBytes, 0, mgr.LoadedBytes)
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{}))
	var olderErr error
	if err := gate.Load(ctx, b2, func(context.Context, inventory.Info) (string, error) {
		olderErr = gate.Load(ctx, b1, ok, opts)

		return dir, nil
	}, opts); err != nil {
		t.Fatalf("load %s: %v", b2, err)
	}
	if _, refused := errors.AsType[*loadcontrol.BudgetRefusedError](olderErr); !refused {
		t.Errorf("load %s = %v, want BudgetRefusedError", b1, olderErr)
	}
	if got, _ := mgr.Get(a1); got.State != inventory.StateLoaded {
		t.Errorf("%s state = %s, want loaded", a1, got.State)
	}
}

// budgetedRuns loads the given runs with no budget, then returns a gate
// whose cap holds just them beside headroom more, and the size of one.
func budgetedRuns(t *testing.T, mgr *inventory.Catalog, ok inventory.BuildFunc, headroom uint64, loaded []inventory.ID, others ...inventory.ID) (*loadcontrol.Gate, *budget.Tracker, uint64) {
	t.Helper()
	mgr.SetIndexRemover(func(inventory.ID) error { return nil })
	setup := budget.New(0, 0, mgr.LoadedBytes)
	setupGate := loadcontrol.New(mgr, setup, budget.NewPlanner(setup, inventory.Policies{}))
	for _, id := range append(slices.Clone(loaded), others...) {
		if err := mgr.Register(t.Context(), id, "n", ""); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range loaded {
		if err := setupGate.Load(t.Context(), id, ok, inventory.GatedLoadOptions{EstimateBytes: 1}); err != nil {
			t.Fatal(err)
		}
	}
	info, _ := mgr.Get(loaded[0])
	n := uint64(len(loaded))
	tracker := budget.New((n+headroom)*info.IndexBytes, headroom*info.IndexBytes, mgr.LoadedBytes)

	return loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{})), tracker, info.IndexBytes
}

// Two auto-loads building side by side each replace a run of their own:
// the second can't count on the disk the first will free.
func TestGate_Load_OverlappingAutoLoadsReplaceDifferentRuns(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	a1, a2, b1 := inventory.ID("a/inv/2026-01-01T00-00Z"), inventory.ID("a/inv/2026-01-02T00-00Z"), inventory.ID("b/inv/2026-01-01T00-00Z")
	c1, d1 := inventory.ID("c/inv/2026-01-01T00-00Z"), inventory.ID("d/inv/2026-01-01T00-00Z")
	gate, tracker, size := budgetedRuns(t, mgr, ok, 0, []inventory.ID{a1, a2, b1}, c1, d1)
	opts := inventory.GatedLoadOptions{EstimateBytes: size}
	var second error
	if err := gate.Load(ctx, c1, func(context.Context, inventory.Info) (string, error) {
		if got, _ := mgr.Get(a1); got.State != inventory.StateLoaded {
			t.Errorf("%s is %s while its replacement builds, want loaded", a1, got.State)
		}
		second = gate.Load(ctx, d1, ok, opts)

		return dir, nil
	}, opts); err != nil {
		t.Fatalf("load %s: %v", c1, err)
	}
	if _, refused := errors.AsType[*loadcontrol.BudgetRefusedError](second); !refused {
		t.Errorf("load %s = %v, want a refusal: only %s could go, for %s", d1, second, a1, c1)
	}
	for id, want := range map[inventory.ID]inventory.State{a1: inventory.StateNotLoaded, a2: inventory.StateLoaded, b1: inventory.StateLoaded, c1: inventory.StateLoaded} {
		if got, _ := mgr.Get(id); got.State != want {
			t.Errorf("%s state = %s, want %s", id, got.State, want)
		}
	}
	if over := tracker.Over(); over != 0 {
		t.Errorf("%d bytes over the cap", over)
	}
}

// A load by hand keeps the runs it replaces until its index is built, so
// one that fails or is cancelled costs none.
func TestGate_Load_ManualLoadEvictsOnlyOnceBuilt(t *testing.T) {
	a1, c1 := inventory.ID("a/inv/2026-01-01T00-00Z"), inventory.ID("c/inv/2026-01-01T00-00Z")
	for _, tc := range []struct {
		name     string
		buildErr error
		want     inventory.State
	}{
		{"built", nil, inventory.StateNotLoaded},
		{"failed", errBuildFailed, inventory.StateLoaded},
		{"cancelled", context.Canceled, inventory.StateLoaded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := inventory.NewCatalog(nil)
			defer mgr.Close()
			dir := buildIndexDir(t)
			ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
			// With a headroom the new index would fit in, which it must not fill.
			gate, tracker, size := budgetedRuns(t, mgr, ok, 1, []inventory.ID{a1}, c1)
			err := gate.Load(t.Context(), c1, func(context.Context, inventory.Info) (string, error) {
				if got, _ := mgr.Get(a1); got.State != inventory.StateLoaded {
					t.Errorf("%s is %s during the build, want loaded", a1, got.State)
				}

				return dir, tc.buildErr
			}, inventory.GatedLoadOptions{EstimateBytes: size, Pin: true})
			if !errors.Is(err, tc.buildErr) {
				t.Errorf("load = %v, want %v", err, tc.buildErr)
			}
			if got, _ := mgr.Get(a1); got.State != tc.want {
				t.Errorf("%s is %s after the load, want %s", a1, got.State, tc.want)
			}
			if short := tracker.Short(); short != 0 {
				t.Errorf("%d bytes of the headroom in use", short)
			}
		})
	}
}

// A load by hand whose index doesn't fit on the volume beside the runs it
// replaces is refused before it builds, and says what to do.
func TestGate_Load_ManualLoadNeedsRoomBesideTheRunsItReplaces(t *testing.T) {
	a1, c1 := inventory.ID("a/inv/2026-01-01T00-00Z"), inventory.ID("c/inv/2026-01-01T00-00Z")
	for _, tc := range []struct {
		name    string
		free    func(size uint64) (uint64, error)
		refused bool
	}{
		{"enough", func(size uint64) (uint64, error) { return size, nil }, false},
		{"too little", func(size uint64) (uint64, error) { return size - 1, nil }, true},
		{"unknown", func(uint64) (uint64, error) { return 0, errBuildFailed }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := inventory.NewCatalog(nil)
			defer mgr.Close()
			dir := buildIndexDir(t)
			ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
			_, tracker, size := budgetedRuns(t, mgr, ok, 0, []inventory.ID{a1}, c1)
			gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{}),
				loadcontrol.WithDiskFree(func() (uint64, error) { return tc.free(size) }))

			if fit, err := gate.Fit(c1, size); err != nil || fit.Fits == tc.refused || fit.VolumeShort != tc.refused {
				t.Errorf("fit = %+v, %v; want refused %v", fit, err, tc.refused)
			}
			err := gate.Load(t.Context(), c1, ok, inventory.GatedLoadOptions{EstimateBytes: size, Pin: true})
			refusal, refused := errors.AsType[*loadcontrol.BudgetRefusedError](err)
			if refused != tc.refused || !refused && err != nil {
				t.Fatalf("load = %v, want refused %v", err, tc.refused)
			}
			if !refused {
				return
			}
			if !strings.Contains(refusal.Error(), budget.BothOnDiskReason) {
				t.Errorf("refusal %q doesn't say why", refusal)
			}
			if got, _ := mgr.Get(a1); got.State != inventory.StateLoaded {
				t.Errorf("%s is %s after a refused load, want loaded", a1, got.State)
			}
		})
	}
}

// The headroom isn't there to be filled: an auto-load that fits in it
// still evicts what it planned to, and only what an index outgrew its
// estimate by stays in it.
func TestGate_Load_AutoLoadKeepsTheHeadroomFree(t *testing.T) {
	a1, a2, c1 := inventory.ID("a/inv/2026-01-01T00-00Z"), inventory.ID("a/inv/2026-01-02T00-00Z"), inventory.ID("c/inv/2026-01-01T00-00Z")
	for _, tc := range []struct {
		name   string
		shrink uint64 // the estimate falls short of the index by this
		inUse  uint64 // of the headroom, before the load
	}{{"estimate right", 0, 0}, {"index over its estimate", 10, 5}} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := inventory.NewCatalog(nil)
			defer mgr.Close()
			dir := buildIndexDir(t)
			ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
			_, _, size := budgetedRuns(t, mgr, ok, 0, []inventory.ID{a1, a2}, c1)
			headroom := size * 3 / 2
			tracker := budget.New(2*size+headroom-tc.inUse, headroom, mgr.LoadedBytes)
			gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{}))
			if err := gate.Load(t.Context(), c1, ok, inventory.GatedLoadOptions{EstimateBytes: size - tc.shrink}); err != nil {
				t.Fatal(err)
			}
			for id, want := range map[inventory.ID]inventory.State{a1: inventory.StateNotLoaded, a2: inventory.StateLoaded, c1: inventory.StateLoaded} {
				if got, _ := mgr.Get(id); got.State != want {
					t.Errorf("%s state = %s, want %s", id, got.State, want)
				}
			}
		})
	}
}

// The runs an auto-load planned to evict were loaded by hand while it
// built: its index stays, in the headroom.
func TestGate_Load_AutoLoadFallsBackToTheHeadroom(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	a1, a2, c1 := inventory.ID("a/inv/2026-01-01T00-00Z"), inventory.ID("a/inv/2026-01-02T00-00Z"), inventory.ID("c/inv/2026-01-01T00-00Z")
	gate, tracker, size := budgetedRuns(t, mgr, ok, 1, []inventory.ID{a1, a2}, c1)
	if err := gate.Load(t.Context(), c1, func(ctx context.Context, _ inventory.Info) (string, error) {
		return dir, reloadByHand(ctx, mgr, a1, dir)
	}, inventory.GatedLoadOptions{EstimateBytes: size}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []inventory.ID{a1, a2, c1} {
		if got, _ := mgr.Get(id); got.State != inventory.StateLoaded {
			t.Errorf("%s state = %s, want loaded", id, got.State)
		}
	}
	if over := tracker.Over(); over != 0 {
		t.Errorf("%d bytes over the cap", over)
	}
}

// The disk an auto-load claimed stays its own when the claimed run goes
// before it is built, and Fit says what a load by hand is then told.
func TestGate_Load_ClaimedDiskIsNotGivenAway(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	a1, a2, c1 := inventory.ID("a/inv/2026-01-01T00-00Z"), inventory.ID("a/inv/2026-01-02T00-00Z"), inventory.ID("c/inv/2026-01-01T00-00Z")
	gate, _, size := budgetedRuns(t, mgr, ok, 0, []inventory.ID{a1}, a2, c1)
	if err := gate.Load(ctx, a2, func(context.Context, inventory.Info) (string, error) {
		if fit, err := gate.Fit(c1, size); err != nil || fit.Fits {
			t.Errorf("fit while the only run is claimed = %+v, %v; want a refusal", fit, err)
		}
		if err := mgr.Unload(ctx, a1); err != nil {
			t.Error(err)
		}
		err := gate.Load(ctx, c1, ok, inventory.GatedLoadOptions{EstimateBytes: size, Pin: true})
		if _, refused := errors.AsType[*loadcontrol.BudgetRefusedError](err); !refused {
			t.Errorf("load %s = %v, want a refusal", c1, err)
		}

		return dir, nil
	}, inventory.GatedLoadOptions{EstimateBytes: size}); err != nil {
		t.Fatalf("load %s: %v", a2, err)
	}
}

// With the headroom in use, a load by hand is refused before it evicts
// anything unless evicting makes enough room.
func TestGate_Load_ManualLoadCountsHeadroomInUse(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	a1, b1, c1 := inventory.ID("a/inv/2026-01-01T00-00Z"), inventory.ID("b/inv/2026-01-01T00-00Z"), inventory.ID("c/inv/2026-01-01T00-00Z")
	_, _, size := budgetedRuns(t, mgr, ok, 0, []inventory.ID{a1, b1}, c1)
	if err := reloadByHand(t.Context(), mgr, b1, dir); err != nil {
		t.Fatal(err)
	}
	tracker := budget.New(2*size, size/2, mgr.LoadedBytes)
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{}))
	if fit, err := gate.Fit(c1, size); err != nil || fit.Fits || fit.FreeBytes != 2*size-size/2-size {
		t.Errorf("fit = %+v, %v; want a refusal with what a would leave free", fit, err)
	}
	err := gate.Load(t.Context(), c1, ok, inventory.GatedLoadOptions{EstimateBytes: size, Pin: true})
	if refused, isRefusal := errors.AsType[*loadcontrol.BudgetRefusedError](err); !isRefusal || refused.Plan.Refusal == "" {
		t.Errorf("load = %v, want a refusal with its reason", err)
	}
	if got, _ := mgr.Get(a1); got.State != inventory.StateLoaded {
		t.Errorf("%s state = %s, want loaded: nothing is evicted for a refused load", a1, got.State)
	}
}

// Pages ask Fit for every run they show, so it doesn't wait for an
// eviction held up by a reader.
func TestGate_Fit_DoesNotWaitForAnEviction(t *testing.T) {
	ctx := t.Context()
	mgr := inventory.NewCatalog(nil)
	defer mgr.Close()
	dir := buildIndexDir(t)
	ok := func(context.Context, inventory.Info) (string, error) { return dir, nil }
	a1, c1 := inventory.ID("a/inv/2026-01-01T00-00Z"), inventory.ID("c/inv/2026-01-01T00-00Z")
	gate, _, size := budgetedRuns(t, mgr, ok, 0, []inventory.ID{a1}, c1)
	release := holdReaders(t, mgr, a1)
	loadErr := make(chan error, 1)
	go func() {
		loadErr <- gate.Load(ctx, c1, ok, inventory.GatedLoadOptions{EstimateBytes: size, Pin: true})
	}()
	awaitFirstUnloaded(t, mgr, a1)
	fitErr := make(chan error, 1)
	go func() {
		_, err := gate.Fit(c1, size)
		fitErr <- err
	}()
	select {
	case err := <-fitErr:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Error("Fit waits for the eviction")
	}
	release()
	if err := <-loadErr; err != nil {
		t.Errorf("load %s: %v", c1, err)
	}
}
