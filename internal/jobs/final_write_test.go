package jobs_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
)

var errDiskIO = errors.New("disk I/O error")

// flakyFinalStore refuses the first failures writes of a final state.
type flakyFinalStore struct {
	*jobs.Store

	failures atomic.Int32
}

func (f *flakyFinalStore) Upsert(ctx context.Context, j jobs.Job) error {
	if j.State.IsTerminal() && f.failures.Add(-1) >= 0 {
		return errDiskIO
	}

	return f.Store.Upsert(ctx, j) //nolint:wrapcheck // a pass-through fake
}

func runOneJob(t *testing.T, failures int32) (*jobs.Scheduler, *jobs.Store, jobs.Job) {
	t.Helper()
	db := openTestDB(t)
	inv, err := inventory.NewStore(db)
	if err != nil {
		t.Fatal(err)
	}
	if err := inv.Upsert(t.Context(), inventory.Info{ID: "src/inv/run", Name: "n", Path: "p", State: inventory.StateNotLoaded}); err != nil {
		t.Fatal(err)
	}
	store := &flakyFinalStore{Store: jobs.NewStore(db)}
	store.failures.Store(failures)
	sched := jobs.NewSchedulerForTest(store, jobs.NewBus(0), time.Hour)
	job, err := sched.Submit(t.Context(), "src/inv/run", jobs.KindBuild, func(_ context.Context, report func(jobs.Update)) error {
		report(jobs.Update{Stage: "building", Stages: []jobs.StageRecord{{Name: "building", StartedAt: time.Now()}}})

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sched.Shutdown(context.WithoutCancel(t.Context())); err != nil {
		t.Fatal(err)
	}

	return sched, store.Store, job
}

// A final write that fails once left the job "running" in the store until
// the server restarted.
func TestScheduler_RetriesTheFinalWrite(t *testing.T) {
	_, store, job := runOneJob(t, 2)
	got, err := store.Get(t.Context(), job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !got.State.IsTerminal() {
		t.Errorf("stored state = %s after two failed final writes, want a final state", got.State)
	}
}

// When the final write never lands, the stored job must not read as
// running for ever.
func TestScheduler_SettledAbortsAJobNoRunHolds(t *testing.T) {
	sched, store, job := runOneJob(t, 1000)
	stored, err := store.Get(t.Context(), job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !stored.State.IsLive() {
		t.Fatalf("stored state = %s, want the live state the lost write left", stored.State)
	}
	got := sched.Settled(t.Context(), store, stored)
	if got.State != jobs.StateAborted || got.Error == "" {
		t.Errorf("Settled = %s %q, want aborted with a reason", got.State, got.Error)
	}
	for _, st := range got.Stages {
		if st.InProgress() {
			t.Errorf("stage %s still in progress", st.Name)
		}
	}
}

// A job the scheduler runs is what the store says it is.
func TestScheduler_SettledKeepsARunningJob(t *testing.T) {
	db := openTestDB(t)
	store := jobs.NewStore(db)
	sched := jobs.NewSchedulerForTest(&recordingStore{}, jobs.NewBus(0), time.Hour)
	release := make(chan struct{})
	job, err := sched.Submit(t.Context(), "src/inv/run", jobs.KindBuild, func(context.Context, func(jobs.Update)) error {
		<-release

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := sched.Settled(t.Context(), store, job); got.State != job.State {
		t.Errorf("Settled = %s, want %s", got.State, job.State)
	}
	close(release)
	if err := sched.Shutdown(context.WithoutCancel(t.Context())); err != nil {
		t.Fatal(err)
	}
}

// heldFinalStore holds the first write of a final state, once done, until
// release closes.
type heldFinalStore struct {
	*jobs.Store

	once            sync.Once
	stored, release chan struct{}
}

func (h *heldFinalStore) Upsert(ctx context.Context, j jobs.Job) error {
	err := h.Store.Upsert(ctx, j)
	if j.State.IsTerminal() {
		h.once.Do(func() {
			close(h.stored)
			<-h.release
		})
	}

	return err //nolint:wrapcheck // a pass-through fake
}

// Once the store says a job failed, a load of its inventory starts a new
// one rather than joining the job that ended.
func TestScheduler_SubmitAfterStoredFailure(t *testing.T) {
	_, plain, bus := newScheduler(t)
	store := &heldFinalStore{Store: plain, stored: make(chan struct{}), release: make(chan struct{})}
	sched := jobs.NewSchedulerForTest(store, bus, time.Hour)
	failed, err := sched.Submit(t.Context(), "src/inv1", jobs.KindBuild, func(context.Context, func(jobs.Update)) error {
		return errDiskIO
	})
	if err != nil {
		t.Fatal(err)
	}
	<-store.stored
	hold := make(chan struct{})
	next, err := sched.Submit(t.Context(), "src/inv1", jobs.KindBuild, func(context.Context, func(jobs.Update)) error {
		<-hold

		return nil
	})
	if err != nil || next.ID == failed.ID {
		t.Errorf("Submit = job %s, %v; want a new job after %s", next.ID, err, failed.ID)
	}
	if live := sched.Live(); len(live) != 1 || live[0].ID != next.ID {
		t.Errorf("Live = %+v, want job %s alone", live, next.ID)
	}
	close(store.release)
	waitForState(t, plain, next.ID, jobs.StateRunning)
	if j, ok := sched.LiveForInventory("src/inv1"); !ok || j.ID != next.ID {
		t.Errorf("LiveForInventory = %s, %v; want %s", j.ID, ok, next.ID)
	}
	close(hold)
	if err := sched.Shutdown(context.WithoutCancel(t.Context())); err != nil {
		t.Fatal(err)
	}
}
