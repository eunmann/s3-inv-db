package autoload_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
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
	onList   func()             // runs inside List, e.g. to model a user edit mid-poll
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
	if f.onList != nil {
		f.onList()
	}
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

func (f *fakeLoader) AutoLoad(_ context.Context, disc inventory.Inventory, _ events.ProgressFunc, _ *events.Bus) error {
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

func newFakeStores(t *testing.T) (*inventory.ConfigStore, *inventory.Catalog) {
	t.Helper()
	db := openTestDB(t)
	cs := inventory.NewConfigStore(db)
	store, _ := inventory.NewStore(db)
	mgr := inventory.NewCatalog(store)

	return cs, mgr
}

func TestAutoLoader_PicksNewestUnloadedRun(t *testing.T) {
	cs, mgr := newFakeStores(t)
	_ = cs.Upsert(t.Context(), inventory.Config{Source: "bkt", Name: "inv", AutoLoad: true, RetentionCount: 2})

	disc := &fakeDiscovery{
		enabled: true,
		views: []inventory.MergedInventory{
			{SourceBucket: "bkt", Name: "inv", Run: "2026-01-01T00-00Z", ManifestKey: "k1", State: inventory.StateNotLoaded},
			{SourceBucket: "bkt", Name: "inv", Run: "2026-01-02T00-00Z", ManifestKey: "k2", State: inventory.StateNotLoaded},
			{SourceBucket: "bkt", Name: "inv", Run: "2026-01-03T00-00Z", ManifestKey: "k3", State: inventory.StateNotLoaded},
		},
	}
	ldr := &fakeLoader{}
	sub := &inlineSubmitter{}
	a := autoload.New(autoload.Config{}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: sub, History: noJobs{}, ConfigStore: cs, Manager: mgr}, nil)
	a.Tick(t.Context())

	if len(ldr.loaded) != 1 {
		t.Fatalf("expected 1 load, got %d", len(ldr.loaded))
	}
	if got := ldr.loaded[0]; got != "bkt/inv/2026-01-03T00-00Z" {
		t.Errorf("loaded %q, want newest run", got)
	}
	// The load must have been routed through the scheduler, not called
	// directly — that's the whole point of the jobmgr integration.
	if len(sub.submitted) != 1 || sub.submitted[0] != "bkt/inv/2026-01-03T00-00Z" {
		t.Errorf("submitted = %v, want one job for the newest run", sub.submitted)
	}
}

func TestAutoLoader_SkipsConfigsWithAutoLoadOff(t *testing.T) {
	cs, mgr := newFakeStores(t)
	_ = cs.Upsert(t.Context(), inventory.Config{Source: "bkt", Name: "inv", AutoLoad: false})

	disc := &fakeDiscovery{
		enabled: true,
		views: []inventory.MergedInventory{
			{SourceBucket: "bkt", Name: "inv", Run: "2026-01-01T00-00Z", ManifestKey: "k1"},
		},
	}
	ldr := &fakeLoader{}
	a := autoload.New(autoload.Config{}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, ConfigStore: cs, Manager: mgr}, nil)
	a.Tick(t.Context())
	if len(ldr.loaded) != 0 {
		t.Errorf("expected 0 loads (auto-load off), got %d", len(ldr.loaded))
	}
}

func TestAutoLoader_SkipsUserUnloadedRuns(t *testing.T) {
	cs, mgr := newFakeStores(t)
	_ = cs.Upsert(t.Context(), inventory.Config{Source: "bkt", Name: "inv", AutoLoad: true})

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
	a := autoload.New(autoload.Config{}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, ConfigStore: cs, Manager: mgr}, nil)
	a.Tick(t.Context())
	if len(ldr.loaded) != 0 {
		t.Errorf("expected 0 loads (user-unloaded), got %d", len(ldr.loaded))
	}
}

func TestAutoLoader_PollFailureSetsBackoff(t *testing.T) {
	cs, mgr := newFakeStores(t)
	_ = cs.Upsert(t.Context(), inventory.Config{Source: "bkt", Name: "inv", AutoLoad: true})

	disc := &fakeDiscovery{enabled: true, listErr: errBoom}
	a := autoload.New(autoload.Config{}, autoload.Deps{Discovery: disc, Loader: (&fakeLoader{}).AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, ConfigStore: cs, Manager: mgr}, nil)
	a.Tick(t.Context())
	cfg, err := cs.Get(t.Context(), "bkt", "inv")
	if err != nil {
		t.Fatalf("get cfg: %v", err)
	}
	if cfg.PollFailureCount != 1 {
		t.Errorf("PollFailureCount = %d, want 1", cfg.PollFailureCount)
	}
	if cfg.LastPollError != "boom" {
		t.Errorf("LastPollError = %q, want boom", cfg.LastPollError)
	}
	if cfg.PollBackoffUntil.IsZero() {
		t.Error("PollBackoffUntil should be set after a poll failure")
	}
}

func TestBackoffDelay(t *testing.T) {
	const minB = time.Minute
	const maxB = time.Hour
	cases := []struct {
		count uint32
		want  time.Duration
	}{
		{0, time.Minute},
		{1, 2 * time.Minute},
		{2, 4 * time.Minute},
		{5, 32 * time.Minute},
		{6, time.Hour},
		{32, time.Hour},
		{99, time.Hour},
	}
	for _, c := range cases {
		got := autoload.BackoffDelay(minB, maxB, c.count)
		if got != c.want {
			t.Errorf("backoffDelay(%d) = %v, want %v", c.count, got, c.want)
		}
	}
}

func TestAutoLoader_BackoffSuppressesPolling(t *testing.T) {
	cs, mgr := newFakeStores(t)
	future := time.Now().Add(time.Hour)
	_ = cs.Upsert(t.Context(), inventory.Config{Source: "bkt", Name: "inv", AutoLoad: true, PollBackoffUntil: future})

	disc := &fakeDiscovery{enabled: true}
	a := autoload.New(autoload.Config{}, autoload.Deps{Discovery: disc, Loader: (&fakeLoader{}).AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, ConfigStore: cs, Manager: mgr}, nil)
	a.Tick(t.Context())
	if disc.listCall != 0 {
		t.Errorf("Discovery.List should be skipped during backoff, got %d calls", disc.listCall)
	}
}

func TestAutoLoader_SkipsDuplicateSubmission(t *testing.T) {
	cs, mgr := newFakeStores(t)
	_ = cs.Upsert(t.Context(), inventory.Config{Source: "bkt", Name: "inv", AutoLoad: true})

	disc := &fakeDiscovery{
		enabled: true,
		views: []inventory.MergedInventory{
			{SourceBucket: "bkt", Name: "inv", Run: "2026-01-01T00-00Z", ManifestKey: "k1", State: inventory.StateNotLoaded},
		},
	}
	ldr := &fakeLoader{}
	// Scheduler reports a live job already exists for this inventory.
	sub := &inlineSubmitter{err: jobs.ErrDuplicateInventory}
	a := autoload.New(autoload.Config{}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: sub, History: noJobs{}, ConfigStore: cs, Manager: mgr}, nil)
	a.Tick(t.Context())

	if len(sub.submitted) != 1 {
		t.Fatalf("expected 1 submit attempt, got %d", len(sub.submitted))
	}
	if len(ldr.loaded) != 0 {
		t.Errorf("loader must not run when the scheduler reports a duplicate, got %d", len(ldr.loaded))
	}
}

func TestAutoLoader_LoadFailureRecordsBackoff(t *testing.T) {
	cs, mgr := newFakeStores(t)
	_ = cs.Upsert(t.Context(), inventory.Config{Source: "bkt", Name: "inv", AutoLoad: true})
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
	a := autoload.New(autoload.Config{}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, ConfigStore: cs, Manager: mgr}, nil)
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
	cs, mgr := newFakeStores(t)
	if err := cs.SetPolicy(t.Context(), "bkt", "inv", true, 2); err != nil {
		t.Fatal(err)
	}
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
	a := autoload.New(autoload.Config{}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, ConfigStore: cs, Manager: mgr}, nil)
	a.Tick(t.Context())

	if len(ldr.loaded) != 0 {
		t.Errorf("loaded %v, want nothing: the newest 2 runs are already held", ldr.loaded)
	}
}

// A poll must not overwrite a policy change the user saved while the
// poll's S3 listing was running.
func TestAutoLoader_PollKeepsConcurrentPolicyChange(t *testing.T) {
	cs, mgr := newFakeStores(t)
	if err := cs.SetPolicy(t.Context(), "bkt", "inv", true, 2); err != nil {
		t.Fatal(err)
	}
	disc := &fakeDiscovery{enabled: true, onList: func() {
		if err := cs.SetPolicy(t.Context(), "bkt", "inv", false, 5); err != nil {
			t.Error(err)
		}
	}}
	a := autoload.New(autoload.Config{}, autoload.Deps{Discovery: disc, Loader: (&fakeLoader{}).AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, ConfigStore: cs, Manager: mgr}, nil)
	a.Tick(t.Context())

	cfg, err := cs.Get(t.Context(), "bkt", "inv")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AutoLoad || cfg.RetentionCount != 5 {
		t.Errorf("config after poll = %+v, want the user's change (auto_load off, retention 5)", cfg)
	}
	if cfg.LastPolledAt.IsZero() {
		t.Error("poll did not record LastPolledAt")
	}
}

// TestAutoLoader_PollNowTicksBeforeTheInterval: PollNow runs a poll
// right away instead of at the next interval (POST /api/indexes/refresh).
func TestAutoLoader_PollNowTicksBeforeTheInterval(t *testing.T) {
	cs, mgr := newFakeStores(t)
	_ = cs.Upsert(t.Context(), inventory.Config{Source: "bkt", Name: "inv", AutoLoad: true, RetentionCount: 2})
	disc := &fakeDiscovery{enabled: true}
	a := autoload.New(autoload.Config{PollInterval: time.Hour},
		autoload.Deps{Discovery: disc, Loader: (&fakeLoader{}).AutoLoad, Submitter: &inlineSubmitter{}, History: noJobs{}, ConfigStore: cs, Manager: mgr}, nil)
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
	cs := inventory.NewConfigStore(db)
	store, err := inventory.NewStore(db)
	if err != nil {
		t.Fatal(err)
	}
	mgr := inventory.NewCatalog(store)
	t.Cleanup(func() { _ = mgr.Close() })
	_ = cs.Upsert(t.Context(), inventory.Config{Source: "bkt", Name: "inv", AutoLoad: true, RetentionCount: 2})
	jobStore := jobs.NewStore(db)
	sched := jobs.NewScheduler(jobStore, jobs.NewBus(0))
	t.Cleanup(func() { _ = sched.Shutdown(context.Background()) })

	disc := &fakeDiscovery{
		enabled: true,
		catalog: mgr,
		views:   []inventory.MergedInventory{{SourceBucket: "bkt", Name: "inv", Run: "2026-01-03T00-00Z", ManifestKey: "k3", State: inventory.StateNotLoaded}},
	}
	ldr := &fakeLoader{}
	a := autoload.New(autoload.Config{}, autoload.Deps{Discovery: disc, Loader: ldr.AutoLoad, Submitter: sched, History: noJobs{}, ConfigStore: cs, Manager: mgr}, nil)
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
	cs := inventory.NewConfigStore(db)
	store, err := inventory.NewStore(db)
	if err != nil {
		t.Fatal(err)
	}
	mgr := inventory.NewCatalog(store)
	t.Cleanup(func() { _ = mgr.Close() })
	_ = cs.Upsert(t.Context(), inventory.Config{Source: "bkt", Name: "inv", AutoLoad: true, RetentionCount: 2})
	jobStore := jobs.NewStore(db)
	sched := jobs.NewScheduler(jobStore, jobs.NewBus(0))
	t.Cleanup(func() { _ = sched.Shutdown(context.Background()) })

	disc := &fakeDiscovery{
		enabled: true,
		catalog: mgr,
		views:   []inventory.MergedInventory{{SourceBucket: "bkt", Name: "inv", Run: "2026-01-03T00-00Z", ManifestKey: "k3"}},
	}
	started := make(chan inventory.ID, 4)
	hang := func(ctx context.Context, d inventory.Inventory, _ events.ProgressFunc, _ *events.Bus) error {
		started <- d.CompositeID()
		<-ctx.Done()

		return ctx.Err()
	}
	a := autoload.New(autoload.Config{}, autoload.Deps{Discovery: disc, Loader: hang, Submitter: sched, History: jobStore, ConfigStore: cs, Manager: mgr}, nil)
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
	cs, mgr := newFakeStores(t)
	t.Cleanup(func() { _ = mgr.Close() })
	disc := &fakeDiscovery{enabled: true, catalog: mgr}
	for _, src := range []string{"a", "b"} {
		if err := cs.SetPolicy(ctx, src, "inv", true, 1); err != nil {
			t.Fatal(err)
		}
		disc.views = append(disc.views, inventory.MergedInventory{SourceBucket: src, Name: "inv", Run: "2026-01-01T00-00Z", ManifestKey: "k"})
	}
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
	size := manifest.TotalBytes()

	tracker := budget.New(size*3/2, 0, mgr.LoadedBytes)
	gate := loadcontrol.New(mgr, tracker, budget.NewPlanner(tracker, nil))
	builds := 0
	load := func(ctx context.Context, inv inventory.Inventory, _ events.ProgressFunc, _ *events.Bus) error {
		return gate.Load(ctx, inv.CompositeID(), func(context.Context, inventory.Info) (string, error) {
			builds++

			return dir, nil
		}, inventory.GatedLoadOptions{EstimateBytes: size})
	}
	a := autoload.New(autoload.Config{}, autoload.Deps{Discovery: disc, Loader: load, Submitter: &inlineSubmitter{}, History: noJobs{}, ConfigStore: cs, Manager: mgr}, nil)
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
		if !strings.Contains(info.Error, budget.KeptRunsReason) || !info.AutoLoadBackoffUntil.After(time.Now()) || info.AutoLoadFailureCount != 1 {
			t.Errorf("refused run: error %q, retry %v, failures %d; want the reason and one backoff", info.Error, info.AutoLoadBackoffUntil, info.AutoLoadFailureCount)
		}
	}
	if loaded != 1 {
		t.Errorf("%d runs loaded, want 1", loaded)
	}
}
