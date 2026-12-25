package handlers_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/extsort/events"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/go-chi/chi/v5"
)

// Sentinel errors for fake S3 / build failures used across multiple
// table tests. The err113 linter forbids errors.New("...") at call
// sites, so the sentinels are wrapped via fmt.Errorf where the caller
// needs to add context.
var (
	errFakeS3Throttled = errors.New("s3: throttled")
	errFakeNetwork     = errors.New("network broken")
)

type fakeDiscoverer struct {
	listErr   error
	findErr   error
	findResp  inventory.Inventory
	bucket    string
	listResp  []inventory.Inventory
	listCalls atomic.Int64
	findCalls atomic.Int64
}

func (f *fakeDiscoverer) List(context.Context) ([]inventory.Inventory, error) {
	f.listCalls.Add(1)

	return f.listResp, f.listErr
}

func (f *fakeDiscoverer) Find(_ context.Context, _, _, _ string) (inventory.Inventory, error) {
	f.findCalls.Add(1)

	return f.findResp, f.findErr
}
func (f *fakeDiscoverer) Bucket() string { return f.bucket }

type fakeBuilder struct {
	buildErr  error
	buildResp string
}

func (f *fakeBuilder) BuildWith(_ context.Context, _ inventory.CacheKey, _ string, _ events.ProgressFunc, _ *events.Bus) (string, error) {
	return f.buildResp, f.buildErr
}

func newDiscoveredHandlers(t *testing.T, disc inventory.Discoverer, ldr inventory.IndexBuilder) *handlers.Handlers {
	t.Helper()
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	opts := []handlers.Option{handlers.WithDiscoverer(disc)}
	if ldr != nil {
		opts = append(opts, handlers.WithLoader(ldr))
	}

	return newWiredHandlers(t, mgr, opts...)
}

func waitForJobInState(t *testing.T, store *jobs.Store, invID inventory.ID, state jobs.State) jobs.Job {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		js, err := store.ListForInventory(t.Context(), invID)
		if err == nil {
			for i := range js {
				if js[i].State == state {
					return js[i]
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("no job for %s reached state %s within deadline", invID, state)

	return jobs.Job{}
}

func chiCtxWithParams(r *http.Request, pairs ...string) *http.Request {
	rctx := chi.NewRouteContext()
	for i := 0; i+1 < len(pairs); i += 2 {
		rctx.URLParams.Add(pairs[i], pairs[i+1])
	}

	return r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, rctx))
}

func TestLoadDiscoveredRun_FindError(t *testing.T) {
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findErr: errFakeS3Throttled},
		&fakeBuilder{},
	)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/partials/discovered/b/i/load", http.NoBody)
	req = chiCtxWithParams(req, "src", "b", "id", "i", "run", "2026-05-13T03-00Z")
	w := httptest.NewRecorder()
	h.LoadDiscoveredRun(w, req)
	if w.Code != http.StatusBadGateway {
		t.Errorf("status = %d, want 502", w.Code)
	}
}

func TestLoadDiscoveredRun_NoCompletedRuns(t *testing.T) {
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: inventory.Inventory{SourceBucket: "b", Name: "i"}},
		&fakeBuilder{},
	)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/partials/discovered/b/i/load", http.NoBody)
	req = chiCtxWithParams(req, "src", "b", "id", "i", "run", "2026-05-13T03-00Z")
	w := httptest.NewRecorder()
	h.LoadDiscoveredRun(w, req)
	if w.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", w.Code)
	}
	if !strings.Contains(w.Body.String(), "no completed run") {
		t.Errorf("body = %q, want mention of no completed run", w.Body.String())
	}
}

func TestLoadDiscoveredRun_AcceptsBuildError(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "2026-05-13T03-00Z", ManifestKey: "k/2026-05-13T03-00Z/manifest.json"}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: disc, bucket: "dst"},
		&fakeBuilder{buildErr: errFakeNetwork},
	)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/partials/discovered/b/i/load", http.NoBody)
	req = chiCtxWithParams(req, "src", "b", "id", "i", "run", "2026-05-13T03-00Z")
	w := httptest.NewRecorder()
	h.LoadDiscoveredRun(w, req)
	if w.Code != http.StatusAccepted {
		t.Errorf("status = %d, want 202", w.Code)
	}

	final := waitForJobInState(t, h.JobStoreForTest(), disc.CompositeID(), jobs.StateFailed)
	if !strings.Contains(final.Error, "network broken") {
		t.Errorf("job error = %q, want to contain 'network broken'", final.Error)
	}
}

// buildMinimalIndex builds a real, loadable index in a tmpdir with a
// single object, returning the index directory. Used to drive an
// inventory into StateLoaded for the short-circuit test below.
func buildMinimalIndex(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "index")

	agg := extsort.NewAggregator(1, 0)
	agg.AddObject("only/object.bin", 100, tiers.Standard)
	rows := agg.Drain()
	extsort.SortPrefixRows(rows)

	builder, err := extsort.NewIndexBuilder(dir, "")
	if err != nil {
		t.Fatalf("NewIndexBuilder: %v", err)
	}
	for _, r := range rows {
		if err := builder.Add(r); err != nil {
			t.Fatalf("builder.Add: %v", err)
		}
	}
	if err := builder.Finalize(); err != nil {
		t.Fatalf("builder.Finalize: %v", err)
	}

	return dir
}

// TestLoadDiscoveredRun_AlreadyLoadedShortCircuits pins the
// defense-in-depth branch: when the live Manager already holds the run
// in StateLoaded (typical cause: the page was rendered against a stale
// discovery snapshot before my overlay fix), hitting Load must NOT
// submit a job. Submitting one would race the SSE subscriber on the
// way out and could leave the row stuck on "Loading…".
func TestLoadDiscoveredRun_AlreadyLoadedShortCircuits(t *testing.T) {
	disc := inventory.Inventory{
		SourceBucket: "b", Name: "i", Run: "2026-05-13T03-00Z",
		ManifestKey: "k/2026-05-13T03-00Z/manifest.json",
	}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: disc, bucket: "dst"},
		&fakeBuilder{},
	)

	// Hydrate the manager into a real StateLoaded by pointing it at a
	// minimal built index. Anything less goes via the indexread.Open
	// failure path and lands in StateError instead.
	indexDir := buildMinimalIndex(t)
	composite := disc.CompositeID()
	if err := h.ManagerForTest().Hydrate(t.Context(), inventory.Info{
		ID:    composite,
		Name:  "b/i @ 2026-05-13T03-00Z",
		Path:  "s3://b/k/2026-05-13T03-00Z/manifest.json",
		State: inventory.StateLoaded,
	}, indexDir); err != nil {
		t.Fatalf("hydrate: %v", err)
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/partials/discovered/b/i/load", http.NoBody)
	req = chiCtxWithParams(req, "src", "b", "id", "i", "run", "2026-05-13T03-00Z")
	w := httptest.NewRecorder()
	h.LoadDiscoveredRun(w, req)

	if w.Code != http.StatusNoContent {
		t.Errorf("status = %d, want 204 (short-circuit, no job submitted); body=%s", w.Code, w.Body.String())
	}
	// And no build job should have been created.
	_, err := h.JobStoreForTest().LatestForInventory(t.Context(), composite)
	if !errors.Is(err, jobs.ErrStoreNotFound) {
		t.Errorf("LatestForInventory err = %v, want ErrStoreNotFound (no job submitted)", err)
	}
}

// loadAPI posts the JSON load of id and returns the status and answer.
func loadAPI(t *testing.T, h *handlers.Handlers, id inventory.ID) (int, client.Inventory) {
	t.Helper()
	w := httptest.NewRecorder()
	h.LoadInventoryAPI(w, chiCtxWithParams(httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/inventories/x/load", http.NoBody), "id", string(id)))
	var out client.Inventory
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("%d %s: %v", w.Code, w.Body, err)
	}

	return w.Code, out
}

// TestLoadInventoryAPI_DiscoveredRun: a discovered run is built from S3
// in the background, never opened as a folder, and the answer names the
// job; a failed one gets the next attempt and a running one is joined.
func TestLoadInventoryAPI_DiscoveredRun(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "2026-05-13T03-00Z", ManifestKey: "k/2026-05-13T03-00Z/manifest.json"}
	id := disc.CompositeID()

	t.Run("builds, then conflicts", func(t *testing.T) {
		dir := buildTestIndex(t, []costObj{{"x", 1, tiers.Standard}}, true)
		h := newDiscoveredHandlers(t, &fakeDiscoverer{findResp: disc, bucket: "dst"}, &fakeBuilder{buildResp: dir})
		code, inv := loadAPI(t, h, id)
		if code != http.StatusAccepted || inv.Job == nil || inv.Job.ID == "" {
			t.Fatalf("load = %d %+v, want 202 with a job", code, inv)
		}
		if done := waitForJobInState(t, h.JobStoreForTest(), id, jobs.StateSucceeded); string(done.ID) != inv.Job.ID {
			t.Errorf("job %s succeeded, want %s", done.ID, inv.Job.ID)
		}
		if code, _ := loadAPI(t, h, id); code != http.StatusConflict {
			t.Errorf("load of a loaded run = %d, want 409", code)
		}
		if got := getJSON[client.Inventory](t, h.GetInventoryAPI, "/api/inventories/x", "id", string(id)); got.Job == nil || got.Job.ID != inv.Job.ID || got.State != client.StateLoaded {
			t.Errorf("inventory = %+v (job %+v), want it loaded by %s", got, got.Job, inv.Job.ID)
		}
	})
	t.Run("joins a running build", func(t *testing.T) {
		h := newDiscoveredHandlers(t, &fakeDiscoverer{findResp: disc, bucket: "dst"}, &fakeBuilder{})
		seedInventoryRow(t, h.ManagerForTest(), id)
		held := holdJob(t, h, id, jobs.Update{})
		if code, inv := loadAPI(t, h, id); code != http.StatusAccepted || inv.Job == nil || inv.Job.ID != string(held.ID) || inv.Job.State != client.JobRunning {
			t.Errorf("load = %d %+v, want 202 with job %s", code, inv.Job, held.ID)
		}
	})
	t.Run("follows a failed build", func(t *testing.T) {
		h := newDiscoveredHandlers(t, &fakeDiscoverer{findResp: disc, bucket: "dst"}, &fakeBuilder{buildErr: errFakeNetwork})
		_, first := loadAPI(t, h, id)
		failed := waitForJobInState(t, h.JobStoreForTest(), id, jobs.StateFailed)
		if got := getJSON[client.Inventory](t, h.GetInventoryAPI, "/api/inventories/x", "id", string(id)); got.Job == nil || got.Job.State != client.JobFailed || !strings.Contains(got.Job.Error, errFakeNetwork.Error()) {
			t.Errorf("job = %+v, want it failed with %v", got.Job, errFakeNetwork)
		}
		code, next := loadAPI(t, h, id)
		if code != http.StatusAccepted || next.Job == nil || next.Job.ID == first.Job.ID || string(failed.ID) != first.Job.ID {
			t.Errorf("second load = %d %+v, want a new job after %s", code, next.Job, first.Job.ID)
		}
	})
	t.Run("refuses", func(t *testing.T) {
		for name, tc := range map[string]struct {
			disc *fakeDiscoverer
			want int
		}{
			"a run S3 lacks":        {&fakeDiscoverer{findErr: inventory.ErrRunNotFound}, http.StatusNotFound},
			"a run without results": {&fakeDiscoverer{findResp: inventory.Inventory{SourceBucket: "b", Name: "i"}}, http.StatusNotFound},
			"when S3 fails":         {&fakeDiscoverer{findErr: errFakeS3Throttled}, http.StatusBadGateway},
		} {
			if code, _ := loadAPI(t, newDiscoveredHandlers(t, tc.disc, &fakeBuilder{}), id); code != tc.want {
				t.Errorf("%s: load = %d, want %d", name, code, tc.want)
			}
		}
		h := newWiredHandlers(t, nil)
		seedInventoryRow(t, h.ManagerForTest(), id)
		if code, _ := loadAPI(t, h, id); code != http.StatusServiceUnavailable {
			t.Errorf("without a source: load = %d, want 503", code)
		}
		if info, _ := h.ManagerForTest().Get(id); info.State != inventory.StateNotLoaded {
			t.Errorf("without a source the run ends %s, want it left not loaded", info.State)
		}
	})
}

func TestUnloadDiscoveredRun_NotFound(t *testing.T) {
	h := newDiscoveredHandlers(t, &fakeDiscoverer{}, &fakeBuilder{})
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/partials/discovered/b/i/unload", http.NoBody)
	req = chiCtxWithParams(req, "src", "b", "id", "i", "run", "2026-05-13T03-00Z")
	w := httptest.NewRecorder()
	h.UnloadDiscoveredRun(w, req)
	if w.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404 for missing inventory", w.Code)
	}
}

func TestDiscoveryEnabled_ReflectsWiring(t *testing.T) {
	bare := newTestHandlers(t)
	if bare.DiscoveryEnabled() {
		t.Error("DiscoveryEnabled() = true on bare handler, want false")
	}
	wired := newDiscoveredHandlers(t, &fakeDiscoverer{}, &fakeBuilder{})
	if !wired.DiscoveryEnabled() {
		t.Error("DiscoveryEnabled() = false with discoverer+builder wired, want true")
	}
}

func TestListDiscoveredAPI_DisabledReturns503(t *testing.T) {
	h := newTestHandlers(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/discovered", http.NoBody)
	w := httptest.NewRecorder()
	h.ListDiscoveredAPI(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", w.Code)
	}
	if !strings.Contains(w.Body.String(), "discovery not configured") {
		t.Errorf("body missing reason: %s", w.Body.String())
	}
}

func TestListDiscoveredAPI_DiscovererErrorReturns502(t *testing.T) {
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{listErr: errFakeS3Throttled},
		&fakeBuilder{},
	)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/discovered", http.NoBody)
	w := httptest.NewRecorder()
	h.ListDiscoveredAPI(w, req)
	if w.Code != http.StatusBadGateway {
		t.Errorf("status = %d, want 502", w.Code)
	}
	if strings.Contains(w.Body.String(), "throttled") {
		t.Errorf("internal error leaked to client: %s", w.Body.String())
	}
}

func TestListDiscoveredAPI_SuccessReturnsJSON(t *testing.T) {
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{listResp: []inventory.Inventory{
			{SourceBucket: "b1", Name: "i1", Run: "2026-05-13T03-00Z"},
			{SourceBucket: "b1", Name: "i2"},
		}},
		&fakeBuilder{},
	)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/discovered", http.NoBody)
	w := httptest.NewRecorder()
	h.ListDiscoveredAPI(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	if !strings.Contains(w.Body.String(), `"b1"`) {
		t.Errorf("body missing expected source bucket: %s", w.Body.String())
	}
}

// A lookup refused for a bad name or a missing run is the client's
// request, not an S3 failure: it was answered 502 and logged as an
// error, which read like an outage.
func TestDiscoveredFindErrors_MapToClientStatuses(t *testing.T) {
	const run = "2026-05-13T03-00Z"
	cases := []struct {
		err  error
		want int
	}{
		{fmt.Errorf("find: %w: %q/%q", inventory.ErrInvalidName, "Bad_Src", "i"), http.StatusBadRequest},
		{fmt.Errorf("find: %w: b/i/%s", inventory.ErrRunNotFound, run), http.StatusNotFound},
		{errFakeS3Throttled, http.StatusBadGateway},
	}
	for _, tc := range cases {
		h := newDiscoveredHandlers(t, &fakeDiscoverer{findErr: tc.err, bucket: "dst"}, &fakeBuilder{})
		calls := map[string]func(http.ResponseWriter, *http.Request){
			"load": h.LoadDiscoveredRun,
		}
		for name, call := range calls {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/partials/discovered/b/i/"+run, http.NoBody)
			req = chiCtxWithParams(req, "src", "b", "id", "i", "run", run)
			w := httptest.NewRecorder()
			call(w, req)
			if w.Code != tc.want {
				t.Errorf("%s with %v: status = %d, want %d", name, tc.err, w.Code, tc.want)
			}
		}

		composite := inventory.ID("b/i/" + run)
		seedInventoryRow(t, h.ManagerForTest(), composite)
		prev := jobs.Job{ID: "j-fail", InventoryID: composite, Kind: jobs.KindBuild, State: jobs.StateFailed}
		if err := h.JobStoreForTest().Upsert(t.Context(), prev); err != nil {
			t.Fatalf("seed: %v", err)
		}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/jobs/j-fail/retry", http.NoBody)
		req = chiCtxWithParams(req, "id", "j-fail")
		w := httptest.NewRecorder()
		h.RetryJob(w, req)
		if w.Code != tc.want {
			t.Errorf("retry with %v: status = %d, want %d", tc.err, w.Code, tc.want)
		}
	}
}
