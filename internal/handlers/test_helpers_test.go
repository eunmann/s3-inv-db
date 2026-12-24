package handlers_test

import (
	"context"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/budget"
	"github.com/eunmann/s3-inv-db/internal/dbtest"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
)

// newWiredHandlers builds a Handlers backed by an in-memory SQLite DB.
// Tests that need to inject their own inventory.Catalog pass it via mgr;
// the rest of the required deps are constructed here.
func newWiredHandlers(t *testing.T, mgr *inventory.Catalog, opts ...handlers.Option) *handlers.Handlers {
	t.Helper()
	h, _ := newWiredHandlersWithConfigs(t, mgr, opts...)

	return h
}

// newWiredHandlersWithConfigs is newWiredHandlers that also returns the
// config store, for tests asserting on persisted configuration.
func newWiredHandlersWithConfigs(tb testing.TB, mgr *inventory.Catalog, opts ...handlers.Option) (*handlers.Handlers, *inventory.ConfigStore) {
	tb.Helper()

	return newWiredHandlersAt(tb, "", mgr, opts...)
}

// newWiredHandlersAt is newWiredHandlersWithConfigs serving under base.
func newWiredHandlersAt(tb testing.TB, base templates.BasePath, mgr *inventory.Catalog, opts ...handlers.Option) (*handlers.Handlers, *inventory.ConfigStore) {
	tb.Helper()
	db := dbtest.OpenMemDB(tb)
	invStore, err := inventory.NewStore(db)
	if err != nil {
		tb.Fatalf("inventory store: %v", err)
	}
	if mgr == nil {
		mgr = inventory.NewCatalog(invStore)
		tb.Cleanup(func() { _ = mgr.Close() })
	} else {
		mgr.AttachStoreForTest(invStore)
	}
	renderer, err := templates.New(templates.WithBasePath(base))
	if err != nil {
		tb.Fatalf("renderer: %v", err)
	}
	jobStore := jobs.NewStore(db)
	jobBus := jobs.NewBus(8)
	jobMgr := jobs.NewScheduler(jobStore, jobBus)
	configStore := inventory.NewConfigStore(db)
	tracker := budget.New(0, 0, mgr.LoadedBytes)

	return handlers.New(
		mgr, renderer, pricing.DefaultUSEast1Prices(),
		handlers.Deps{
			JobMgr:      jobMgr,
			JobStore:    jobStore,
			JobBus:      jobBus,
			ConfigStore: configStore,
			Tracker:     tracker,
		},
		opts...,
	), configStore
}

// holdJob submits a build of id that reports u and then runs until the
// test ends, and returns its job. Every live job a page shows is one the
// scheduler holds.
func holdJob(t *testing.T, h *handlers.Handlers, id inventory.ID, u jobs.Update, opts ...jobs.SubmitOption) jobs.Job {
	t.Helper()
	job, err := h.JobManagerForTest().Submit(t.Context(), id, jobs.KindBuild, func(ctx context.Context, report func(jobs.Update)) error {
		report(u)
		<-ctx.Done()

		return ctx.Err()
	}, opts...)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	t.Cleanup(func() { _ = h.JobManagerForTest().Cancel(job.ID) })
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		if live, ok := h.JobManagerForTest().LiveForInventory(id); ok && live.State == jobs.StateRunning && live.Stage == u.Stage {
			return live
		}
		if time.Now().After(deadline) {
			t.Fatalf("job for %s never ran", id)
		}
	}
}
