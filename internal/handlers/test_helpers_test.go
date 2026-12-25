package handlers_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/PuerkitoBio/goquery"
	"github.com/eunmann/s3-inv-db/internal/budget"
	"github.com/eunmann/s3-inv-db/internal/dbtest"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// newWiredHandlers builds a Handlers backed by an in-memory SQLite DB.
// Tests that need to inject their own inventory.Catalog pass it via mgr;
// the rest of the required deps are constructed here.
func newWiredHandlers(tb testing.TB, mgr *inventory.Catalog, opts ...handlers.Option) *handlers.Handlers {
	tb.Helper()

	return newWiredHandlersAt(tb, "", mgr, opts...)
}

// newWiredHandlersAt is newWiredHandlers serving under base.
func newWiredHandlersAt(tb testing.TB, base templates.BasePath, mgr *inventory.Catalog, opts ...handlers.Option) *handlers.Handlers {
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
	tracker := budget.New(0, 0, mgr.LoadedBytes)

	return handlers.New(
		mgr, renderer, pricing.DefaultUSEast1Prices(),
		handlers.Deps{
			JobMgr:   jobMgr,
			JobStore: jobStore,
			JobBus:   jobBus,
			Tracker:  tracker,
		},
		opts...,
	)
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

// squash joins the words of a page's text by single spaces.
func squash(s string) string { return strings.Join(strings.Fields(s), " ") }

// seedInventoryRow registers a composite ID so the jobs FK constraint
// is satisfied for directly-inserted fixture jobs.
func seedInventoryRow(t *testing.T, mgr *inventory.Catalog, id inventory.ID) {
	t.Helper()
	if err := mgr.Register(t.Context(), id, "test", "s3://test/manifest.json"); err != nil {
		t.Fatalf("seed inventory %s: %v", id, err)
	}
}

const missingChunkErr = "gated load src/inv/2026-10-24T03-00Z: load src/inv/2026-10-24T03-00Z: build index: run pipeline: ingest phase: chunk worker: chunk 1: download object: " +
	"download s3://dst/src/inv/data/chunk-0001.csv.gz: operation error S3: GetObject, https response error StatusCode: 404, RequestID: RD3RNTQ2KIO4OQZ6, HostID: Cx6k=, NoSuchKey: The specified key does not exist."

// overviewRuns are one configuration's six runs, newest first: the
// latest not loaded, two loaded (1 GiB, then 3 GiB), one whose build
// failed and two older ones never loaded.
var overviewRuns = []string{
	"2026-10-27T03-00Z", // latest, not loaded
	"2026-10-26T03-00Z", // loaded, 3 GiB
	"2026-10-25T03-00Z", // not loaded
	"2026-10-24T03-00Z", // build failed
	"2026-10-23T03-00Z", // loaded, 1 GiB
	"2026-10-22T03-00Z", // not loaded
}

func runID(run string) inventory.ID { return inventory.ID("src/inv/" + run) }

// extraRun is a run of another configuration, loaded when it has
// objects.
type extraRun struct {
	inv  inventory.Inventory
	objs []costObj
}

// newOverviewHandlers wires handlers over overviewRuns with the two
// loaded runs' indexes built and the failed run's job recorded, plus
// any extra runs.
func newOverviewHandlers(t *testing.T, extra ...extraRun) *handlers.Handlers {
	t.Helper()

	return newOverviewHandlersAt(t, "", nil, extra...)
}

// newOverviewHandlersAt is newOverviewHandlers serving under base, with
// opts.
func newOverviewHandlersAt(t *testing.T, base templates.BasePath, opts []handlers.Option, extra ...extraRun) *handlers.Handlers {
	t.Helper()
	list := make([]inventory.Inventory, 0, len(overviewRuns)+len(extra))
	for _, run := range overviewRuns {
		list = append(list, inventory.Inventory{
			SourceBucket: "src", Name: "inv", Run: run,
			ManifestKey: "src/inv/" + run + "/manifest.json", FileFormat: "CSV", FileCount: 80, TotalBytes: 4096,
		})
	}
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	registerCostIndex(t, mgr, runID(overviewRuns[4]), []costObj{{"a/x", gib, tiers.Standard}})
	registerCostIndex(t, mgr, runID(overviewRuns[1]), []costObj{{"a/x", gib, tiers.Standard}, {"b/y", 2 * gib, tiers.Standard}})
	for i := range extra {
		e := &extra[i]
		list = append(list, e.inv)
		if len(e.objs) > 0 {
			registerCostIndex(t, mgr, e.inv.CompositeID(), e.objs)
		}
	}
	opts = append([]handlers.Option{
		handlers.WithDiscoverer(&fakeDiscoverer{listResp: list, bucket: "dst"}),
		handlers.WithLoader(&fakeBuilder{}),
	}, opts...)
	h := newWiredHandlersAt(t, base, mgr, opts...)
	failed := runID(overviewRuns[3])
	if err := mgr.Register(t.Context(), failed, "inv", "s3://dst/manifest.json"); err != nil {
		t.Fatal(err)
	}
	job := jobs.Job{
		ID: "job-failed", InventoryID: failed, Kind: jobs.KindBuild, State: jobs.StateFailed, Error: missingChunkErr,
		StartedAt: time.Unix(5, 0), FinishedAt: time.Unix(10, 0),
		Stages: []jobs.StageRecord{{Name: "downloading", StartedAt: time.Unix(5, 0), Duration: 5 * time.Second, Err: missingChunkErr}},
	}
	if err := h.JobStoreForTest().Upsert(t.Context(), job); err != nil {
		t.Fatal(err)
	}

	return h
}

// browseURL opens prefix in the run id on the Browse page.
func browseURL(id, prefix string) string {
	v := templates.BrowseView{Inventory: id}
	if p := inventory.ID(id).Split(); p.OK {
		v = templates.BrowseView{Inventory: p.Source + "/" + p.Inventory, Run: p.Run}
	}

	return templates.BasePath("").BrowseLink(v, prefix)
}

func getOverview(t *testing.T, h *handlers.Handlers) *goquery.Document {
	t.Helper()
	w := httptest.NewRecorder()
	h.Overview(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody))
	if w.Code != http.StatusOK {
		t.Fatalf("overview: status %d: %s", w.Code, w.Body)
	}

	return parseHTML(t, w.Body.String())
}

// runsHTML is the Runs page of the inventory config, "<source>/<name>".
func runsHTML(t *testing.T, h *handlers.Handlers, config, query string) string {
	t.Helper()
	src, name, _ := strings.Cut(config, "/")
	w := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/runs/"+config+query, http.NoBody)
	h.RunsPage(w, chiCtxWithParams(req, "src", src, "name", name))
	if w.Code != http.StatusOK {
		t.Fatalf("runs of %s: status %d: %s", config, w.Code, w.Body)
	}

	return w.Body.String()
}

func getRuns(t *testing.T, h *handlers.Handlers, config, query string) *goquery.Document {
	t.Helper()

	return parseHTML(t, runsHTML(t, h, config, query))
}
