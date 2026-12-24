package handlers_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
)

func TestRetryJob_MissingJobReturns404(t *testing.T) {
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{},
		&fakeBuilder{},
	)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/jobs/does-not-exist/retry", http.NoBody)
	req = chiCtxWithParams(req, "id", "does-not-exist")
	w := httptest.NewRecorder()
	h.RetryJob(w, req)
	if w.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404; body=%s", w.Code, w.Body.String())
	}
}

func TestRetryJob_NonBuildKindReturns409(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "r"}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: disc, bucket: "dst"},
		&fakeBuilder{},
	)
	composite := disc.CompositeID()
	seedInventoryRow(t, h.ManagerForTest(), composite)
	prev := jobs.Job{
		ID: "j-unload", InventoryID: composite, Kind: jobs.KindUnload,
		State: jobs.StateFailed,
	}
	if err := h.JobStoreForTest().Upsert(t.Context(), prev); err != nil {
		t.Fatalf("seed: %v", err)
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/jobs/j-unload/retry", http.NoBody)
	req = chiCtxWithParams(req, "id", "j-unload")
	w := httptest.NewRecorder()
	h.RetryJob(w, req)
	if w.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409; body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "build") {
		t.Errorf("body should mention build-jobs-only: %s", w.Body.String())
	}
}

func TestRetryJob_NonTerminalReturns409(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "r"}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: disc, bucket: "dst"},
		&fakeBuilder{},
	)
	composite := disc.CompositeID()
	seedInventoryRow(t, h.ManagerForTest(), composite)
	id := string(holdJob(t, h, composite, jobs.Update{}).ID)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/jobs/"+id+"/retry", http.NoBody)
	req = chiCtxWithParams(req, "id", id)
	w := httptest.NewRecorder()
	h.RetryJob(w, req)
	if w.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409; body=%s", w.Code, w.Body.String())
	}
}

func TestRetryJob_SucceededReturns409(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "r"}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: disc, bucket: "dst"},
		&fakeBuilder{},
	)
	composite := disc.CompositeID()
	seedInventoryRow(t, h.ManagerForTest(), composite)
	prev := jobs.Job{
		ID: "j-ok", InventoryID: composite, Kind: jobs.KindBuild,
		State: jobs.StateSucceeded,
	}
	if err := h.JobStoreForTest().Upsert(t.Context(), prev); err != nil {
		t.Fatalf("seed: %v", err)
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/jobs/j-ok/retry", http.NoBody)
	req = chiCtxWithParams(req, "id", "j-ok")
	w := httptest.NewRecorder()
	h.RetryJob(w, req)
	if w.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409; body=%s", w.Code, w.Body.String())
	}
}

func TestRetryJob_MalformedInventoryIDReturns400(t *testing.T) {
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{},
		&fakeBuilder{},
	)
	// inventoryID with only one segment cannot be split into src/inv/run.
	bad := inventory.ID("two/parts")
	seedInventoryRow(t, h.ManagerForTest(), bad)
	prev := jobs.Job{
		ID: "j-bad", InventoryID: bad, Kind: jobs.KindBuild,
		State: jobs.StateFailed,
	}
	if err := h.JobStoreForTest().Upsert(t.Context(), prev); err != nil {
		t.Fatalf("seed: %v", err)
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/jobs/j-bad/retry", http.NoBody)
	req = chiCtxWithParams(req, "id", "j-bad")
	w := httptest.NewRecorder()
	h.RetryJob(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", w.Code, w.Body.String())
	}
}

func TestRetryJob_FailedJobSubmitsFollowOn(t *testing.T) {
	disc := inventory.Inventory{
		SourceBucket: "b", Name: "i", Run: "2026-05-13T03-00Z",
		ManifestKey: "k/2026-05-13T03-00Z/manifest.json",
	}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: disc, bucket: "dst"},
		&fakeBuilder{},
	)
	composite := disc.CompositeID()
	seedInventoryRow(t, h.ManagerForTest(), composite)
	prev := jobs.Job{
		ID: "prev-fail", InventoryID: composite, Kind: jobs.KindBuild,
		State: jobs.StateFailed, AttemptCount: 1, Error: "synthetic",
	}
	if err := h.JobStoreForTest().Upsert(t.Context(), prev); err != nil {
		t.Fatalf("seed: %v", err)
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/jobs/prev-fail/retry", http.NoBody)
	req = chiCtxWithParams(req, "id", "prev-fail")
	w := httptest.NewRecorder()
	h.RetryJob(w, req)
	if w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body=%s", w.Code, w.Body.String())
	}

	// The follow-on job must link back to prev: PrevJobID set,
	// AttemptCount incremented to 2. (fakeBuilder returns an empty index
	// path, so the build itself fails — the linkage is set at submit
	// time regardless of outcome.)
	followOn := waitForFollowOn(t, h.JobStoreForTest(), composite, "prev-fail")
	if followOn.AttemptCount != 2 {
		t.Errorf("AttemptCount = %d, want 2", followOn.AttemptCount)
	}
}

// waitForFollowOn polls until a job under invID with PrevJobID == prevID
// appears, or fails the test.
func waitForFollowOn(t *testing.T, store *jobs.Store, invID inventory.ID, prevID jobs.ID) jobs.Job {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		jobsList, err := store.ListForInventory(t.Context(), invID)
		if err != nil {
			t.Fatalf("ListForInventory: %v", err)
		}
		for i := range jobsList {
			if jobsList[i].PrevJobID == prevID {
				return jobsList[i]
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("no follow-on job with PrevJobID=%s appeared for %s", prevID, invID)

	return jobs.Job{}
}

// A build whose final state never reached the store isn't running: its
// row and drawer say so, and it can be retried instead of answering 409
// until the server restarts.
func TestLostJob_ReadsAsEndedAndCanBeRetried(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "2026-05-13T03-00Z", ManifestKey: "k/manifest.json"}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{listResp: []inventory.Inventory{disc}, findResp: disc, bucket: "dst"},
		&slowBuilder{delay: time.Minute},
	)
	seedInventoryRow(t, h.ManagerForTest(), disc.CompositeID())
	lost := jobs.Job{ID: "j-lost", InventoryID: disc.CompositeID(), Kind: jobs.KindBuild, State: jobs.StateRunning, Stage: "building", StartedAt: time.Now().Add(-time.Hour)}
	if err := h.JobStoreForTest().Upsert(t.Context(), lost); err != nil {
		t.Fatal(err)
	}
	req := chiCtxWithParams(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/x", http.NoBody), "src", "b", "id", "i", "run", disc.Run)
	for name, page := range map[string]http.HandlerFunc{"inventories": h.InventoriesPage, "drawer": h.RunDrawer} {
		w := httptest.NewRecorder()
		page(w, req)
		if body := w.Body.String(); !strings.Contains(body, "lost track of this build") || strings.Contains(body, "data-live-bar") {
			t.Errorf("%s still shows the lost build as running", name)
		}
	}
	w := httptest.NewRecorder()
	h.RetryJob(w, chiCtxWithParams(httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/jobs/j-lost/retry", http.NoBody), "id", "j-lost"))
	if w.Code != http.StatusAccepted {
		t.Fatalf("retry = %d %s, want 202", w.Code, w.Body)
	}
	live, ok := h.JobManagerForTest().LiveForInventory(disc.CompositeID())
	if !ok {
		t.Fatal("retry started no build")
	}
	_ = h.JobManagerForTest().Cancel(live.ID)
}
