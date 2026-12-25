package autoload_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/autoload"
	"github.com/eunmann/s3-inv-db/internal/budget"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/internal/loadcontrol"
	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/extsort/events"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

// inlineSubmitter stands in for the jobs scheduler: it records the
// submitted inventory IDs and, unless it returns an error, runs the
// work closure synchronously so tests can assert on the load outcome.
type inlineSubmitter struct {
	err       error
	submitted []inventory.ID
}

func (s *inlineSubmitter) Submit(ctx context.Context, invID inventory.ID, _ jobs.Kind, work jobs.Work, _ ...jobs.SubmitOption) (jobs.Job, error) {
	s.submitted = append(s.submitted, invID)
	if s.err != nil {
		return jobs.Job{}, s.err
	}
	_ = work(ctx, func(jobs.Update) {})

	return jobs.Job{ID: "job", InventoryID: invID}, nil
}

// errBoom is the sentinel error used by tests that need to simulate a
// discovery failure.
var errBoom = errors.New("boom")

type fakeDiscovery struct {
	listErr  error
	catalog  *inventory.Catalog // when set, PrepareDiscovered registers here
	views    []inventory.MergedInventory
	listCall int
	mu       sync.Mutex
	enabled  bool
}

func (f *fakeDiscovery) Enabled() bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.enabled
}

func (f *fakeDiscovery) List(_ context.Context) ([]inventory.MergedInventory, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCall++
	if f.listErr != nil {
		return nil, f.listErr
	}

	return f.views, nil
}

// PrepareDiscovered registers the run when the fake has a catalog to
// register into, as the real Discovery does.
func (f *fakeDiscovery) PrepareDiscovered(ctx context.Context, disc inventory.Inventory) error {
	if f.catalog == nil {
		return nil
	}
	err := f.catalog.Register(ctx, disc.CompositeID(), disc.Name, disc.ManifestKey)
	if err != nil && !errors.Is(err, inventory.ErrAlreadyExists) {
		return fmt.Errorf("register: %w", err)
	}

	return nil
}

type fakeLoader struct {
	loadErr   error
	autoLoadE error
	failedOn  inventory.ID
	loaded    []inventory.ID
	mu        sync.Mutex
	failOnce  bool
}

func (f *fakeLoader) AutoLoad(_ context.Context, disc inventory.Inventory, _ events.ProgressFunc, _ *events.Bus, _ func()) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := disc.CompositeID()
	if f.failOnce && f.failedOn != id {
		f.failedOn = id

		return f.autoLoadE
	}
	if f.loadErr != nil {
		return f.loadErr
	}
	f.loaded = append(f.loaded, id)

	return nil
}

// keep turns auto-load on for every configuration, keeping n runs.
func keep(n uint32) inventory.Policies {
	return inventory.Policies{Default: inventory.Policy{AutoLoad: true, Keep: n}}
}

func newCatalog(t *testing.T) *inventory.Catalog {
	t.Helper()
	store, err := inventory.NewStore(openTestDB(t))
	if err != nil {
		t.Fatal(err)
	}

	return inventory.NewCatalog(store)
}

func view(src, run string) inventory.MergedInventory {
	return inventory.MergedInventory{SourceBucket: src, Name: "inv", Run: run, ManifestKey: "k-" + src + run, State: inventory.StateNotLoaded}
}

// One tick queues every kept run that isn't loaded, so a fresh start can
// compare two runs without waiting for the next tick.
func TestAutoLoader_QueuesEveryKeptRunInOneTick(t *testing.T) {
	disc := &fakeDiscovery{enabled: true, views: []inventory.MergedInventory{
		view("a", "2026-01-01T00-00Z"), view("a", "2026-01-02T00-00Z"), view("a", "2026-01-03T00-00Z"),
		view("b", "2026-01-05T00-00Z"), view("b", "2026-01-04T00-00Z"),
		view("c", "2025-12-01T00-00Z"),
	}}
	ldr := &fakeLoader{}
	sub := &inlineSubmitter{}
	a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: sub, History: noJobs{}, Manager: newCatalog(t)}, nil)
	a.Tick(t.Context())

	want := []inventory.ID{
		"b/inv/2026-01-05T00-00Z", "a/inv/2026-01-03T00-00Z", "c/inv/2025-12-01T00-00Z",
		"b/inv/2026-01-04T00-00Z", "a/inv/2026-01-02T00-00Z",
	}
	if diff := cmp.Diff(want, sub.submitted); diff != "" {
		t.Errorf("submitted, every newest run first (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(want, ldr.loaded); diff != "" {
		t.Errorf("loaded (-want +got):\n%s", diff)
	}
}

// A second run stays behind other configurations' newest runs when its
// own newest is already loaded.
func TestAutoLoader_SecondRunWaitsForOthersNewest(t *testing.T) {
	mgr := newCatalog(t)
	if err := mgr.Hydrate(t.Context(), inventory.Info{ID: "a/inv/2026-01-09T00-00Z", State: inventory.StateLoading}, ""); err != nil {
		t.Fatal(err)
	}
	disc := &fakeDiscovery{enabled: true, views: []inventory.MergedInventory{
		view("a", "2026-01-09T00-00Z"), view("a", "2026-01-08T00-00Z"), view("b", "2026-01-01T00-00Z"),
	}}
	sub := &inlineSubmitter{}
	a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: (&fakeLoader{}).AutoLoad, Submitter: sub, History: noJobs{}, Manager: mgr}, nil)
	a.Tick(t.Context())
	if diff := cmp.Diff([]inventory.ID{"b/inv/2026-01-01T00-00Z", "a/inv/2026-01-08T00-00Z"}, sub.submitted); diff != "" {
		t.Errorf("submitted (-want +got):\n%s", diff)
	}
}

// cancelledJobs is the history of runs whose latest build was cancelled.
type cancelledJobs map[inventory.ID]bool

func (c cancelledJobs) LatestForInventory(_ context.Context, id inventory.ID) (jobs.Job, error) {
	if c[id] {
		return jobs.Job{InventoryID: id, State: jobs.StateCancelled}, nil
	}

	return jobs.Job{}, jobs.ErrStoreNotFound
}

// A kept run held back is not replaced by one past retention; the other
// kept run still loads.
func TestAutoLoader_HeldBackRunIsNotReplaced(t *testing.T) {
	const newest, second, older = "2026-01-03T00-00Z", "2026-01-02T00-00Z", "2026-01-01T00-00Z"
	for _, held := range []string{newest, second} {
		id := inventory.ID("a/inv/" + held)
		for _, tc := range []struct {
			name    string
			info    inventory.Info
			history cancelledJobs
		}{
			{name: "unloaded by hand", info: inventory.Info{UserUnloadedAt: time.Now()}},
			{name: "backing off", info: inventory.Info{AutoLoadBackoffUntil: time.Now().Add(time.Hour), AutoLoadFailureCount: 1}},
			{name: "cancelled", history: cancelledJobs{id: true}},
		} {
			t.Run(tc.name+" "+held, func(t *testing.T) {
				mgr := newCatalog(t)
				tc.info.ID, tc.info.State = id, inventory.StateNotLoaded
				if err := mgr.Hydrate(t.Context(), tc.info, ""); err != nil {
					t.Fatal(err)
				}
				disc := &fakeDiscovery{enabled: true, views: []inventory.MergedInventory{view("a", older), view("a", second), view("a", newest)}}
				sub := &inlineSubmitter{}
				a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: (&fakeLoader{}).AutoLoad, Submitter: sub, History: tc.history, Manager: mgr}, nil)
				a.Tick(t.Context())
				other := inventory.ID("a/inv/" + newest)
				if held == newest {
					other = inventory.ID("a/inv/" + second)
				}
				if diff := cmp.Diff([]inventory.ID{other}, sub.submitted); diff != "" {
					t.Errorf("submitted (-want +got):\n%s", diff)
				}
			})
		}
	}
}

func TestAutoLoader_SkipsConfigsWithAutoLoadOff(t *testing.T) {
	mgr := newCatalog(t)

	disc := &fakeDiscovery{
		enabled: true,
		views: []inventory.MergedInventory{
			{SourceBucket: "bkt", Name: "inv", Run: "2026-01-01T00-00Z", ManifestKey: "k1"},
		},
	}
	ldr := &fakeLoader{}
	a := autoload.New(autoload.Config{Policies: inventory.Policies{}}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, Manager: mgr}, nil)
	a.Tick(t.Context())
	if len(ldr.loaded) != 0 {
		t.Errorf("expected 0 loads (auto-load off), got %d", len(ldr.loaded))
	}
}

func TestAutoLoader_SkipsUserUnloadedRuns(t *testing.T) {
	mgr := newCatalog(t)

	// Hydrate an Info that's NotLoaded but carries a UserUnloadedAt
	// stamp — simulating "user manually unloaded earlier".
	id := inventory.ID("bkt/inv/2026-01-01T00-00Z")
	if err := mgr.Hydrate(t.Context(), inventory.Info{
		ID:             id,
		Name:           "x",
		Path:           "p",
		State:          inventory.StateNotLoaded,
		UserUnloadedAt: time.Now().Add(-time.Hour),
	}, ""); err != nil {
		t.Fatalf("hydrate: %v", err)
	}

	disc := &fakeDiscovery{
		enabled: true,
		views: []inventory.MergedInventory{
			{SourceBucket: "bkt", Name: "inv", Run: "2026-01-01T00-00Z", ManifestKey: "k1", State: inventory.StateNotLoaded},
		},
	}
	ldr := &fakeLoader{}
	a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, Manager: mgr}, nil)
	a.Tick(t.Context())
	if len(ldr.loaded) != 0 {
		t.Errorf("expected 0 loads (user-unloaded), got %d", len(ldr.loaded))
	}
}

// Failure after failure, a run waits twice as long, from a minute to a
// day; one the disk budget refuses, which costs no build, at most an hour.
func TestAutoLoader_BackoffDoublesToItsCap(t *testing.T) {
	const id = inventory.ID("a/inv/2026-01-01T00-00Z")
	refused := &loadcontrol.BudgetRefusedError{Plan: budget.Plan{Refusal: "full"}}
	for _, tc := range []struct {
		name string
		err  error
		last time.Duration
	}{{"build failure", errBoom, 24 * time.Hour}, {"budget refusal", refused, time.Hour}} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newCatalog(t)
			disc := &fakeDiscovery{enabled: true, catalog: mgr, views: []inventory.MergedInventory{view("a", id.Split().Run)}}
			sub := &inlineSubmitter{}
			ldr := &fakeLoader{loadErr: tc.err}
			a := autoload.New(autoload.Config{Policies: keep(1)}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: sub, History: noJobs{}, Manager: mgr}, nil)
			now := time.Unix(1_700_000_000, 0)
			a.SetClock(func() time.Time { return now })
			want := time.Minute
			for try := range 14 {
				a.Tick(t.Context())
				info, _ := mgr.Get(id)
				if got := info.AutoLoadBackoffUntil.Sub(now); got != want || len(sub.submitted) != try+1 {
					t.Fatalf("after try %d: wait = %v, %d submitted; want %v", try+1, got, len(sub.submitted), want)
				}
				now = info.AutoLoadBackoffUntil.Add(-time.Second)
				a.Tick(t.Context()) // too early
				now = now.Add(time.Second)
				want = min(2*want, tc.last)
			}
		})
	}
}

func TestAutoLoader_SkipsDuplicateSubmission(t *testing.T) {
	mgr := newCatalog(t)

	disc := &fakeDiscovery{
		enabled: true,
		views: []inventory.MergedInventory{
			{SourceBucket: "bkt", Name: "inv", Run: "2026-01-01T00-00Z", ManifestKey: "k1", State: inventory.StateNotLoaded},
		},
	}
	ldr := &fakeLoader{}
	// Scheduler reports a live job already exists for this inventory.
	sub := &inlineSubmitter{err: jobs.ErrDuplicateInventory}
	a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: sub, History: noJobs{}, Manager: mgr}, nil)
	a.Tick(t.Context())

	if len(sub.submitted) != 1 {
		t.Fatalf("expected 1 submit attempt, got %d", len(sub.submitted))
	}
	if len(ldr.loaded) != 0 {
		t.Errorf("loader must not run when the scheduler reports a duplicate, got %d", len(ldr.loaded))
	}
}

func TestAutoLoader_LoadFailureRecordsBackoff(t *testing.T) {
	mgr := newCatalog(t)
	id := inventory.ID("bkt/inv/2026-01-01T00-00Z")
	if err := mgr.Hydrate(t.Context(), inventory.Info{ID: id, Name: "x", Path: "p", State: inventory.StateNotLoaded}, ""); err != nil {
		t.Fatalf("hydrate: %v", err)
	}

	disc := &fakeDiscovery{
		enabled: true,
		views: []inventory.MergedInventory{
			{SourceBucket: "bkt", Name: "inv", Run: "2026-01-01T00-00Z", ManifestKey: "k1", State: inventory.StateNotLoaded},
		},
	}
	ldr := &fakeLoader{loadErr: errBoom}
	a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, Manager: mgr}, nil)
	a.Tick(t.Context())

	info, ok := mgr.Get(id)
	if !ok {
		t.Fatal("inventory missing after failed load")
	}
	if info.AutoLoadFailureCount != 1 {
		t.Errorf("AutoLoadFailureCount = %d, want 1", info.AutoLoadFailureCount)
	}
	if info.AutoLoadBackoffUntil.IsZero() {
		t.Error("AutoLoadBackoffUntil should be set after a load failure")
	}
}

func runView(run string) inventory.MergedInventory {
	return inventory.MergedInventory{SourceBucket: "bkt", Name: "inv", Run: run, ManifestKey: "k-" + run}
}

// With the newest `retention` runs loaded, an older run must not be
// loaded: doing so evicts a newer run, which the next tick reloads —
// an evict/rebuild loop costing a full S3 download per tick.
func TestAutoLoader_NeverLoadsBeyondRetention(t *testing.T) {
	mgr := newCatalog(t)
	for _, run := range []string{"2026-01-02T00-00Z", "2026-01-03T00-00Z"} {
		// Loading state stands in for loaded: both are skipped as targets.
		if err := mgr.Hydrate(t.Context(), inventory.Info{ID: inventory.ID("bkt/inv/" + run), State: inventory.StateLoading}, ""); err != nil {
			t.Fatal(err)
		}
	}
	disc := &fakeDiscovery{enabled: true, views: []inventory.MergedInventory{
		runView("2026-01-01T00-00Z"), runView("2026-01-02T00-00Z"), runView("2026-01-03T00-00Z"),
	}}
	ldr := &fakeLoader{}
	a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, Manager: mgr}, nil)
	a.Tick(t.Context())

	if len(ldr.loaded) != 0 {
		t.Errorf("loaded %v, want nothing: the newest 2 runs are already held", ldr.loaded)
	}
}

// TestAutoLoader_PollNowTicksBeforeTheInterval: PollNow runs a poll
// right away instead of at the next interval (POST /api/indexes/refresh).
func TestAutoLoader_PollNowTicksBeforeTheInterval(t *testing.T) {
	mgr := newCatalog(t)
	disc := &fakeDiscovery{enabled: true}
	a := autoload.New(autoload.Config{Policies: keep(2), PollInterval: time.Hour},
		autoload.Deps{Discovery: disc, Loader: (&fakeLoader{}).AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, Manager: mgr}, nil)
	calls := func() int {
		disc.mu.Lock()
		defer disc.mu.Unlock()

		return disc.listCall
	}
	waitFor := func(n int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for calls() < n {
			if time.Now().After(deadline) {
				t.Fatalf("polls = %d, want %d", calls(), n)
			}
			time.Sleep(time.Millisecond)
		}
	}
	a.Start(t.Context())
	defer a.Stop()
	waitFor(1) // the poll at start
	a.PollNow()
	waitFor(2)
}

// TestAutoLoader_QueuesARunNeverLoadedByHand: the job row references the
// run's catalog row, so a run the catalog has never seen must be
// registered before its job is queued. Through a real scheduler and job
// store, the auto-load used to fail with a foreign-key error that only
// reached the server log.
func TestAutoLoader_QueuesARunNeverLoadedByHand(t *testing.T) {
	db := openTestDB(t)
	store, err := inventory.NewStore(db)
	if err != nil {
		t.Fatal(err)
	}
	mgr := inventory.NewCatalog(store)
	t.Cleanup(func() { _ = mgr.Close() })
	jobStore := jobs.NewStore(db)
	sched := jobs.NewScheduler(jobStore, jobs.NewBus(0))
	t.Cleanup(func() { _ = sched.Shutdown(context.Background()) })

	disc := &fakeDiscovery{
		enabled: true,
		catalog: mgr,
		views:   []inventory.MergedInventory{{SourceBucket: "bkt", Name: "inv", Run: "2026-01-03T00-00Z", ManifestKey: "k3", State: inventory.StateNotLoaded}},
	}
	ldr := &fakeLoader{}
	a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: sched, History: noJobs{}, Manager: mgr}, nil)
	a.Tick(t.Context())

	deadline := time.Now().Add(2 * time.Second)
	for {
		j, err := jobStore.LatestForInventory(t.Context(), "bkt/inv/2026-01-03T00-00Z")
		if err == nil && j.State == jobs.StateSucceeded {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("auto-load job never succeeded: %+v, %v", j, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// noJobs is the history of runs that never had a build.
type noJobs struct{}

func (noJobs) LatestForInventory(context.Context, inventory.ID) (jobs.Job, error) {
	return jobs.Job{}, jobs.ErrStoreNotFound
}

// A build the user cancelled stays cancelled: the next poll must not
// start it again. A newer run is loaded as usual.
func TestAutoLoader_DoesNotRestartACancelledBuild(t *testing.T) {
	db := openTestDB(t)
	store, err := inventory.NewStore(db)
	if err != nil {
		t.Fatal(err)
	}
	mgr := inventory.NewCatalog(store)
	t.Cleanup(func() { _ = mgr.Close() })
	jobStore := jobs.NewStore(db)
	sched := jobs.NewScheduler(jobStore, jobs.NewBus(0))
	t.Cleanup(func() { _ = sched.Shutdown(context.Background()) })

	disc := &fakeDiscovery{
		enabled: true,
		catalog: mgr,
		views:   []inventory.MergedInventory{{SourceBucket: "bkt", Name: "inv", Run: "2026-01-03T00-00Z", ManifestKey: "k3"}},
	}
	started := make(chan inventory.ID, 4)
	hang := func(ctx context.Context, d inventory.Inventory, _ events.ProgressFunc, _ *events.Bus, _ func()) error {
		started <- d.CompositeID()
		<-ctx.Done()

		return ctx.Err()
	}
	a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: hang, Submitter: sched, History: jobStore, Manager: mgr}, nil)
	a.Tick(t.Context())
	first := <-started
	job, ok := sched.LiveForInventory(first)
	if !ok {
		t.Fatal("no live job for the auto-load")
	}
	if err := sched.Cancel(job.ID); err != nil {
		t.Fatal(err)
	}
	for len(sched.Live()) > 0 {
		time.Sleep(time.Millisecond)
	}

	a.Tick(t.Context())
	if live := sched.Live(); len(live) != 0 {
		t.Fatalf("the poll after a cancel started %v again", live[0].InventoryID)
	}
	disc.views = append(disc.views, inventory.MergedInventory{SourceBucket: "bkt", Name: "inv", Run: "2026-01-04T00-00Z", ManifestKey: "k4"})
	a.Tick(t.Context())
	if got, want := <-started, inventory.ID("bkt/inv/2026-01-04T00-00Z"); got != want {
		t.Errorf("loaded %s, want the newer run %s", got, want)
	}
}

// Two configurations share a cap that fits one run: the one loaded first
// stays, the other is refused with the reason and backs off, and no poll
// builds either again.
func TestAutoLoader_ConfigsSharingACapDoNotEvictEachOther(t *testing.T) {
	ctx := t.Context()
	mgr := newCatalog(t)
	t.Cleanup(func() { _ = mgr.Close() })
	disc := &fakeDiscovery{enabled: true, catalog: mgr}
	for _, src := range []string{"a", "b"} {
		disc.views = append(disc.views, inventory.MergedInventory{SourceBucket: src, Name: "inv", Run: "2026-01-01T00-00Z", ManifestKey: "k"})
	}
	idx := buildIndex(t)
	dir, size := idx.dir, idx.size

	tracker := budget.New(size*3/2, 0, mgr.LoadedBytes)
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, inventory.Policies{Default: inventory.Policy{Keep: 1}}))
	builds := 0
	load := func(ctx context.Context, inv inventory.Inventory, _ events.ProgressFunc, _ *events.Bus, _ func()) error {
		return gate.Load(ctx, inv.CompositeID(), func(context.Context, inventory.Info) (string, error) {
			builds++

			return dir, nil
		}, inventory.GatedLoadOptions{EstimateBytes: size})
	}
	a := autoload.New(autoload.Config{Policies: keep(1)}, autoload.Deps{Discovery: disc, Loader: load, Submitter: &inlineSubmitter{}, History: noJobs{}, Manager: mgr}, nil)
	for range 5 {
		a.Tick(ctx)
	}
	if builds != 1 {
		t.Errorf("built %d times over 5 polls, want once", builds)
	}
	var loaded int
	for _, info := range mgr.List() {
		if info.State == inventory.StateLoaded {
			loaded++

			continue
		}
		if !strings.Contains(info.Error, budget.KeptOtherReason) || !info.AutoLoadBackoffUntil.After(time.Now()) || info.AutoLoadFailureCount != 1 {
			t.Errorf("refused run: error %q, retry %v, failures %d; want the reason and one backoff", info.Error, info.AutoLoadBackoffUntil, info.AutoLoadFailureCount)
		}
	}
	if loaded != 1 {
		t.Errorf("%d runs loaded, want 1", loaded)
	}
}

type testIndex struct {
	dir  string
	size uint64
}

// buildIndex builds a small real index.
func buildIndex(t *testing.T) testIndex {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "index")
	builder, err := extsort.NewIndexBuilder(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	agg := extsort.NewAggregator(1, 0)
	agg.AddObject("x/y", 1, tiers.Standard)
	rows := agg.Drain()
	extsort.SortPrefixRows(rows)
	for _, row := range rows {
		if err := builder.Add(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := builder.Finalize(); err != nil {
		t.Fatal(err)
	}
	manifest, err := format.ReadManifest(dir)
	if err != nil {
		t.Fatal(err)
	}

	return testIndex{dir: dir, size: manifest.TotalBytes()}
}

// clock is a settable time source.
type clock struct{ at atomic.Int64 }

func (c *clock) now() time.Time          { return time.Unix(c.at.Load(), 0) }
func (c *clock) advance(d time.Duration) { c.at.Add(int64(d / time.Second)) }

// Three configurations of two runs share a cap for some of the six. The
// cap goes to the runs in queue order, whatever the concurrency, and no
// later tick builds or evicts anything.
func TestAutoLoader_SharedDiskCapSettles(t *testing.T) {
	const newest, second = "2026-01-02T00-00Z", "2026-01-01T00-00Z"
	order := []inventory.ID{
		"a/inv/" + newest, "b/inv/" + newest, "c/inv/" + newest,
		"a/inv/" + second, "b/inv/" + second, "c/inv/" + second,
	}
	for _, fits := range []int{1, 2, 5, 6} {
		for _, workers := range []int{1, 2, 6} {
			t.Run(fmt.Sprintf("cap for %d, %d at once", fits, workers), func(t *testing.T) {
				testSharedCap(t, order, fits, workers)
			})
		}
	}
}

func testSharedCap(t *testing.T, order []inventory.ID, fits, workers int) {
	t.Helper()
	ctx := t.Context()
	db := openTestDB(t)
	store, err := inventory.NewStore(db)
	if err != nil {
		t.Fatal(err)
	}
	mgr := inventory.NewCatalog(store)
	t.Cleanup(func() { _ = mgr.Close() })
	var evicted atomic.Int32
	mgr.SetIndexRemover(func(inventory.ID) error { evicted.Add(1); return nil })
	jobStore := jobs.NewStore(db)
	sched := jobs.NewScheduler(jobStore, jobs.NewBus(0), jobs.WithMaxConcurrency(workers))
	t.Cleanup(func() { _ = sched.Shutdown(context.Background()) })

	disc := &fakeDiscovery{enabled: true, catalog: mgr}
	for _, id := range order {
		p := id.Split()
		disc.views = append(disc.views, view(p.Source, p.Run))
	}
	idx := buildIndex(t)
	dir, size := idx.dir, idx.size
	tracker := budget.New(size*uint64(fits)+size/2, 0, mgr.LoadedBytes)
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, keep(2)))
	var building, builds atomic.Int32
	var mostMu sync.Mutex
	var most int32
	load := func(ctx context.Context, inv inventory.Inventory, _ events.ProgressFunc, _ *events.Bus, admitted func()) error {
		if inv.Run == "2026-01-02T00-00Z" {
			time.Sleep(2 * time.Millisecond) // a newest run slow to size must still go first
		}

		return gate.Load(ctx, inv.CompositeID(), func(context.Context, inventory.Info) (string, error) {
			n := building.Add(1)
			defer building.Add(-1)
			mostMu.Lock()
			most = max(most, n)
			mostMu.Unlock()
			builds.Add(1)
			if tracker.Over() > 0 {
				t.Errorf("reserved %d and used %d are over the cap %d", tracker.Reserved(), tracker.Used(), tracker.Cap())
			}
			time.Sleep(time.Millisecond)

			return dir, nil
		}, inventory.GatedLoadOptions{EstimateBytes: size, Admitted: admitted})
	}
	a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: load, Submitter: sched, History: jobStore, Manager: mgr}, nil)
	clk := &clock{}
	clk.at.Store(time.Now().Unix())
	a.SetClock(clk.now)
	for tick := range 4 {
		a.Tick(ctx)
		waitIdle(t, sched)
		var loaded []inventory.ID
		for _, id := range order {
			if info, _ := mgr.Get(id); info.State == inventory.StateLoaded {
				loaded = append(loaded, id)
			}
		}
		if diff := cmp.Diff(order[:fits], loaded, cmpopts.EquateEmpty()); diff != "" {
			t.Fatalf("loaded after tick %d (-want +got):\n%s", tick+1, diff)
		}
		clk.advance(25 * time.Hour) // past every backoff
	}
	if got := builds.Load(); got != int32(fits) {
		t.Errorf("%d builds over 4 ticks, want %d", got, fits)
	}
	if got := evicted.Load(); got != 0 {
		t.Errorf("%d evictions, want none", got)
	}
	if most > int32(workers) {
		t.Errorf("%d builds at once, want at most %d", most, workers)
	}
}

func waitIdle(t *testing.T, sched *jobs.Scheduler) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for len(sched.Live()) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("jobs still live: %+v", sched.Live())
		}
		time.Sleep(time.Millisecond)
	}
}

// Two runs arriving together replace the two oldest, one configuration's
// newest run at a time, and other configurations keep theirs.
func TestAutoLoader_ArrivalsReplaceTheOldestRuns(t *testing.T) {
	ctx := t.Context()
	mgr := newCatalog(t)
	t.Cleanup(func() { _ = mgr.Close() })
	mgr.SetIndexRemover(func(inventory.ID) error { return nil })
	disc := &fakeDiscovery{enabled: true, catalog: mgr, views: []inventory.MergedInventory{
		view("a", "2026-01-01T00-00Z"), view("a", "2026-01-02T00-00Z"), view("b", "2026-01-01T00-00Z"), view("b", "2026-01-02T00-00Z"),
	}}
	idx := buildIndex(t)
	dir, size := idx.dir, idx.size
	tracker := budget.New(size*9/2, 0, mgr.LoadedBytes)
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, keep(2)))
	builds := 0
	load := func(ctx context.Context, inv inventory.Inventory, _ events.ProgressFunc, _ *events.Bus, admitted func()) error {
		return gate.Load(ctx, inv.CompositeID(), func(context.Context, inventory.Info) (string, error) {
			builds++

			return dir, nil
		}, inventory.GatedLoadOptions{EstimateBytes: size, Admitted: admitted})
	}
	a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: load, Submitter: &inlineSubmitter{}, History: noJobs{}, Manager: mgr}, nil)
	a.Tick(ctx)
	disc.views = append(disc.views, view("a", "2026-01-03T00-00Z"), view("a", "2026-01-04T00-00Z"))
	a.Tick(ctx)
	a.Tick(ctx)
	var loaded []inventory.ID
	for _, info := range mgr.List() {
		if info.State == inventory.StateLoaded {
			loaded = append(loaded, info.ID)
		}
	}
	slices.Sort(loaded)
	want := []inventory.ID{"a/inv/2026-01-03T00-00Z", "a/inv/2026-01-04T00-00Z", "b/inv/2026-01-01T00-00Z", "b/inv/2026-01-02T00-00Z"}
	if diff := cmp.Diff(want, loaded); diff != "" {
		t.Errorf("loaded (-want +got):\n%s", diff)
	}
	if builds != 6 {
		t.Errorf("%d builds, want 6", builds)
	}
}

// Cancelling a run still queued behind a build lets the runs after it go.
func TestAutoLoader_CancelledQueuedRunDoesNotBlockTheRest(t *testing.T) {
	db := openTestDB(t)
	store, err := inventory.NewStore(db)
	if err != nil {
		t.Fatal(err)
	}
	mgr := inventory.NewCatalog(store)
	t.Cleanup(func() { _ = mgr.Close() })
	jobStore := jobs.NewStore(db)
	sched := jobs.NewScheduler(jobStore, jobs.NewBus(0))
	t.Cleanup(func() { _ = sched.Shutdown(context.Background()) })
	disc := &fakeDiscovery{enabled: true, catalog: mgr, views: []inventory.MergedInventory{
		view("a", "2026-01-03T00-00Z"), view("a", "2026-01-02T00-00Z"), view("a", "2026-01-01T00-00Z"),
	}}
	release := make(chan struct{})
	ran := make(chan string, 3)
	load := func(_ context.Context, inv inventory.Inventory, _ events.ProgressFunc, _ *events.Bus, admitted func()) error {
		admitted()
		<-release
		ran <- inv.Run

		return nil
	}
	a := autoload.New(autoload.Config{Policies: keep(3)}, autoload.Deps{Discovery: disc, Loader: load, Submitter: sched, History: jobStore, Manager: mgr}, nil)
	a.Tick(t.Context())
	queued, ok := sched.LiveForInventory("a/inv/2026-01-02T00-00Z")
	if !ok {
		t.Fatal("the second run isn't queued")
	}
	if err := sched.Cancel(queued.ID); err != nil {
		t.Fatal(err)
	}
	close(release)
	waitIdle(t, sched)
	close(ran)
	if diff := cmp.Diff([]string{"2026-01-03T00-00Z", "2026-01-01T00-00Z"}, slices.Collect(chanSeq(ran))); diff != "" {
		t.Errorf("ran (-want +got):\n%s", diff)
	}
}

func chanSeq(ch <-chan string) func(func(string) bool) {
	return func(yield func(string) bool) {
		for v := range ch {
			if !yield(v) {
				return
			}
		}
	}
}

// bucketOnly is a Discoverer that lists nothing.
type bucketOnly struct{}

func (bucketOnly) List(context.Context) ([]inventory.Inventory, error) { return nil, nil }
func (bucketOnly) Find(context.Context, string, string, string) (inventory.Inventory, error) {
	return inventory.Inventory{}, errBoom
}
func (bucketOnly) Bucket() string { return "dst" }

// overlapBuilder's builds finish once two of them have started.
type overlapBuilder struct {
	both *sync.WaitGroup
	dir  string
}

func (b overlapBuilder) BuildWith(ctx context.Context, _ inventory.CacheKey, _ string, _ events.ProgressFunc, _ *events.Bus) (string, error) {
	b.both.Done()
	met := make(chan struct{})
	go func() { b.both.Wait(); close(met) }()
	select {
	case <-met:
		return b.dir, nil
	case <-time.After(5 * time.Second):
		return "", errBoom
	case <-ctx.Done():
		return "", fmt.Errorf("build: %w", ctx.Err())
	}
}

// Loads wait for those ahead only until they are admitted, so builds
// overlap as the concurrency allows. Through the real Discovery and gate.
func TestAutoLoader_BuildsOverlapOnceAdmitted(t *testing.T) {
	mgr := newCatalog(t)
	t.Cleanup(func() { _ = mgr.Close() })
	idx := buildIndex(t)
	tracker := budget.New(1<<30, 0, mgr.LoadedBytes)
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, keep(2)))
	both := &sync.WaitGroup{}
	both.Add(2)
	loads := inventory.NewDiscovery(mgr,
		inventory.WithBackend(bucketOnly{}, overlapBuilder{both: both, dir: idx.dir}), inventory.WithGate(gate.Load, nil))
	sched := jobs.NewScheduler(nil, jobs.NewBus(0), jobs.WithMaxConcurrency(2))
	t.Cleanup(func() { _ = sched.Shutdown(context.Background()) })
	disc := &fakeDiscovery{enabled: true, catalog: mgr, views: []inventory.MergedInventory{view("a", "2026-01-02T00-00Z"), view("a", "2026-01-01T00-00Z")}}
	a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: loads.AutoLoadWith, Submitter: sched, History: noJobs{}, Manager: mgr}, nil)
	a.Tick(t.Context())
	waitIdle(t, sched)
	for _, info := range mgr.List() {
		if info.State != inventory.StateLoaded {
			t.Errorf("%s is %s (%s), want loaded: the builds didn't overlap", info.ID, info.State, info.Error)
		}
	}
}

// A newest run whose build always fails never costs the older run its
// place under a cap that fits one: the older run stays loaded and is
// built once. Repaired, the newest replaces it.
func TestAutoLoader_BrokenNewestRunKeepsTheOlderLoaded(t *testing.T) {
	ctx := t.Context()
	const newest, older = inventory.ID("a/inv/2026-01-02T00-00Z"), inventory.ID("a/inv/2026-01-01T00-00Z")
	mgr := newCatalog(t)
	t.Cleanup(func() { _ = mgr.Close() })
	mgr.SetIndexRemover(func(inventory.ID) error { return nil })
	disc := &fakeDiscovery{enabled: true, catalog: mgr, views: []inventory.MergedInventory{view("a", older.Split().Run)}}
	idx := buildIndex(t)
	tracker := budget.New(idx.size*3/2, 0, mgr.LoadedBytes)
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, keep(2)))
	broken := true
	builds := map[inventory.ID]int{}
	load := func(ctx context.Context, inv inventory.Inventory, _ events.ProgressFunc, _ *events.Bus, admitted func()) error {
		return gate.Load(ctx, inv.CompositeID(), func(context.Context, inventory.Info) (string, error) {
			builds[inv.CompositeID()]++
			if broken && inv.CompositeID() == newest {
				return "", errBoom
			}

			return idx.dir, nil
		}, inventory.GatedLoadOptions{EstimateBytes: idx.size, Admitted: admitted})
	}
	a := autoload.New(autoload.Config{Policies: keep(2)}, autoload.Deps{Discovery: disc, Loader: load, Submitter: &inlineSubmitter{}, History: noJobs{}, Manager: mgr}, nil)
	clk := &clock{}
	clk.at.Store(time.Now().Unix())
	a.SetClock(clk.now)
	state := func(id inventory.ID) inventory.State {
		info, _ := mgr.Get(id)

		return info.State
	}

	a.Tick(ctx)
	disc.views = append(disc.views, view("a", newest.Split().Run))
	const ticks = 12
	for tick := range ticks {
		clk.advance(25 * time.Hour) // past every backoff
		a.Tick(ctx)
		if got := state(older); got != inventory.StateLoaded {
			t.Fatalf("tick %d: the older run is %s, want loaded", tick+1, got)
		}
	}
	if builds[older] != 1 || builds[newest] != ticks {
		t.Errorf("builds = %v, want the older run once and the newest retried %d times", builds, ticks)
	}
	broken = false
	clk.advance(25 * time.Hour)
	a.Tick(ctx)
	if n, o := state(newest), state(older); n != inventory.StateLoaded || o != inventory.StateNotLoaded {
		t.Errorf("after the repair the newest is %s and the older %s, want loaded and not_loaded", n, o)
	}
}
