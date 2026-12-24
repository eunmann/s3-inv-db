package handlers_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
)

// seedInventoryRow registers a composite ID so the jobs FK constraint
// is satisfied for directly-inserted fixture jobs.
func seedInventoryRow(t *testing.T, mgr *inventory.Catalog, id inventory.ID) {
	t.Helper()
	if err := mgr.Register(t.Context(), id, "test", "s3://test/manifest.json"); err != nil {
		t.Fatalf("seed inventory %s: %v", id, err)
	}
}

func TestRunDrawer_NoInventoryRendersEmpty(t *testing.T) {
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{},
		&fakeBuilder{},
	)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/partials/drawer/missing/foo/r", http.NoBody)
	req = chiCtxWithParams(req, "src", "missing", "id", "foo", "run", "r")
	w := httptest.NewRecorder()
	h.RunDrawer(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	body := w.Body.String()
	if !strings.Contains(body, "No build activity recorded yet") {
		t.Errorf("body missing empty-state copy:\n%s", body)
	}
}

func TestRunDrawer_RendersLatestJobAndStageTimeline(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "r"}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: disc, bucket: "dst"},
		&fakeBuilder{},
	)
	composite := disc.CompositeID()
	seedInventoryRow(t, h.ManagerForTest(), composite)

	now := time.Now().Truncate(time.Second)
	job := jobs.Job{
		ID: "j1", InventoryID: composite, Kind: jobs.KindBuild,
		State:     jobs.StateSucceeded,
		StartedAt: now.Add(-30 * time.Second), FinishedAt: now,
		AttemptCount: 1,
		Stages: []jobs.StageRecord{
			{Name: "preparing", StartedAt: now.Add(-30 * time.Second), EndedAt: now.Add(-29 * time.Second), Duration: time.Second},
			{Name: "downloading", StartedAt: now.Add(-29 * time.Second), EndedAt: now.Add(-15 * time.Second), Duration: 14 * time.Second, Rows: 1500, Bytes: 1024 * 1024},
			{Name: "building", StartedAt: now.Add(-15 * time.Second), EndedAt: now, Duration: 15 * time.Second},
		},
	}
	if err := h.JobStoreForTest().Upsert(t.Context(), job); err != nil {
		t.Fatalf("Upsert job: %v", err)
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/partials/drawer/b/i/r", http.NoBody)
	req = chiCtxWithParams(req, "src", "b", "id", "i", "run", "r")
	w := httptest.NewRecorder()
	h.RunDrawer(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{"Preparing", "Downloading", "Building"} {
		if !strings.Contains(body, want) {
			t.Errorf("body missing stage label %q:\n%s", want, body)
		}
	}
	if !strings.Contains(body, "took ") {
		t.Errorf("body missing 'took ' duration label:\n%s", body)
	}
	if strings.Contains(body, ">Retry<") {
		t.Errorf("succeeded job should not show Retry button:\n%s", body)
	}
}

func TestRunDrawer_FailedJobShowsRetryAndError(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "r"}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: disc, bucket: "dst"},
		&fakeBuilder{},
	)
	composite := disc.CompositeID()
	seedInventoryRow(t, h.ManagerForTest(), composite)

	now := time.Now().Truncate(time.Second)
	job := jobs.Job{
		ID: "j-fail", InventoryID: composite, Kind: jobs.KindBuild,
		State: jobs.StateFailed, Error: "network broken",
		StartedAt: now.Add(-3 * time.Second), FinishedAt: now,
		AttemptCount: 1,
		Stages: []jobs.StageRecord{
			{Name: "downloading", StartedAt: now.Add(-3 * time.Second), EndedAt: now, Duration: 3 * time.Second, Err: "network broken"},
		},
	}
	if err := h.JobStoreForTest().Upsert(t.Context(), job); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/partials/drawer/b/i/r", http.NoBody)
	req = chiCtxWithParams(req, "src", "b", "id", "i", "run", "r")
	w := httptest.NewRecorder()
	h.RunDrawer(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	body := w.Body.String()
	if !strings.Contains(body, ">Retry<") {
		t.Errorf("failed job must show Retry button:\n%s", body)
	}
	if !strings.Contains(body, "network broken") {
		t.Errorf("error message missing:\n%s", body)
	}
}

func TestRunDrawer_LiveJobShowsCancelButton(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "r"}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: disc, bucket: "dst"},
		&fakeBuilder{},
	)
	composite := disc.CompositeID()
	seedInventoryRow(t, h.ManagerForTest(), composite)

	job := holdJob(t, h, composite, jobs.Update{Stage: "downloading"})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/partials/drawer/b/i/r", http.NoBody)
	req = chiCtxWithParams(req, "src", "b", "id", "i", "run", "r")
	w := httptest.NewRecorder()
	h.RunDrawer(w, req)

	body := w.Body.String()
	if !strings.Contains(body, ">Cancel<") {
		t.Errorf("live job must show Cancel button:\n%s", body)
	}
	if !strings.Contains(body, "/api/jobs/"+string(job.ID)+"/cancel") {
		t.Errorf("cancel button must cancel the running job:\n%s", body)
	}
}

func TestRunDrawer_OpenShellHasLiveWiringAndURL(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "r"}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: disc, bucket: "dst"},
		&fakeBuilder{},
	)
	composite := disc.CompositeID()
	seedInventoryRow(t, h.ManagerForTest(), composite)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/partials/drawer/b/i/r", http.NoBody)
	req = chiCtxWithParams(req, "src", "b", "id", "i", "run", "r")
	w := httptest.NewRecorder()
	h.RunDrawer(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	body := w.Body.String()
	if !strings.Contains(body, `id="run-drawer"`) {
		t.Errorf("open shell missing id=run-drawer\n%s", body)
	}
	if !strings.Contains(body, `data-open`) {
		t.Errorf("open shell missing data-open marker\n%s", body)
	}
	for _, want := range []string{
		`data-live-inv="b/i/r"`,
		`hx-trigger="live-refresh"`,
		`hx-get="/partials/drawer/b/i/r"`,
		`hx-select="#run-drawer-body"`,
		`hx-disinherit="*"`,
		`data-background-refresh`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("open shell missing %s\n%s", want, body)
		}
	}

	// Opening names the run in the address, in the page's own history
	// entry. A refresh leaves the address alone: its answer can arrive
	// after the drawer closed.
	for target, want := range map[string]string{"run-drawer": "/inventories#run=b/i/r", "run-drawer-body": ""} {
		req.Header.Set("Hx-Target", target)
		w := httptest.NewRecorder()
		h.RunDrawer(w, req)
		if got := w.Header().Get("Hx-Replace-Url"); got != want {
			t.Errorf("target %s: Hx-Replace-Url = %q, want %q", target, got, want)
		}
		if got := w.Header().Get("Hx-Push-Url"); got != "" {
			t.Errorf("target %s: Hx-Push-Url = %q adds a history entry", target, got)
		}
	}
}

// A run S3 doesn't have can't be loaded: the drawer says so instead of
// offering a Load that fails. S3 not answering is something else.
func TestRunDrawer_RunNotInS3(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("find: %w", inventory.ErrRunNotFound), "no longer in S3, so it can't be loaded"},
		{errFakeS3Throttled, "S3 didn't answer for this run"},
	} {
		h := newDiscoveredHandlers(t, &fakeDiscoverer{findErr: tc.err, bucket: "dst"}, &fakeBuilder{})
		doc := openDrawer(t, h, "2026-10-01T03-00Z").doc
		if !strings.Contains(squash(doc.Text()), tc.want) || doc.Find("[hx-post]").Length() != 0 {
			t.Errorf("%v: %q", tc.err, squash(doc.Text()))
		}
	}
}

func TestRunDrawerClose_ReturnsClosedShellAndClearsHash(t *testing.T) {
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{bucket: "dst"},
		&fakeBuilder{},
	)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/partials/drawer-close", http.NoBody)
	w := httptest.NewRecorder()
	h.RunDrawerClose(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	body := w.Body.String()
	if !strings.Contains(body, `id="run-drawer"`) {
		t.Errorf("closed shell must keep id=run-drawer so the swap target matches\n%s", body)
	}
	if strings.Contains(body, `data-open`) {
		t.Errorf("closed shell must NOT carry data-open\n%s", body)
	}
	if strings.Contains(body, "shadow") || !strings.Contains(body, "hidden") {
		t.Errorf("closed shell still draws\n%s", body)
	}
	// Closing replaces the drawer's history entry: pushing one more made
	// every open and close cost two Back presses.
	if got := w.Header().Get("HX-Replace-Url"); got != "/inventories" {
		t.Errorf("HX-Replace-Url = %q, want /inventories", got)
	}
	if got := w.Header().Get("HX-Push-Url"); got != "" {
		t.Errorf("HX-Push-Url = %q, want none", got)
	}
}

func TestRunDrawer_PrefersInfoLoadDurationForTook(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "r"}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: disc, bucket: "dst"},
		&fakeBuilder{},
	)
	composite := disc.CompositeID()

	if err := h.ManagerForTest().Hydrate(t.Context(), inventory.Info{
		ID: composite, Name: "test", Path: "s3://test/manifest.json",
		State: inventory.StateLoaded, LoadDuration: 81 * time.Millisecond,
	}, t.TempDir()); err != nil {
		t.Fatalf("hydrate: %v", err)
	}

	now := time.Now().Truncate(time.Second)
	job := jobs.Job{
		ID: "j-loaded", InventoryID: composite, Kind: jobs.KindBuild,
		State:     jobs.StateSucceeded,
		StartedAt: now.Add(-time.Second), FinishedAt: now,
		AttemptCount: 1,
		Stages: []jobs.StageRecord{
			{Name: "preparing", Duration: 1 * time.Millisecond},
			{Name: "downloading", Duration: 32 * time.Millisecond},
			{Name: "building", Duration: 44 * time.Millisecond},
		},
	}
	if err := h.JobStoreForTest().Upsert(t.Context(), job); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/partials/drawer/b/i/r", http.NoBody)
	req = chiCtxWithParams(req, "src", "b", "id", "i", "run", "r")
	w := httptest.NewRecorder()
	h.RunDrawer(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "81.0ms") {
		t.Errorf("drawer should show Info.LoadDuration (81.0ms), not stage sum (77ms):\n%s", body)
	}
}

func TestRunDrawer_RendersPrevAttemptsChain(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "r"}
	h := newDiscoveredHandlers(t,
		&fakeDiscoverer{findResp: disc, bucket: "dst"},
		&fakeBuilder{},
	)
	composite := disc.CompositeID()
	seedInventoryRow(t, h.ManagerForTest(), composite)

	t0 := time.Now().Add(-time.Hour).Truncate(time.Second)
	first := jobs.Job{
		ID: "att-1", InventoryID: composite, Kind: jobs.KindBuild,
		State: jobs.StateFailed, AttemptCount: 1, Error: "first boom",
		StartedAt: t0, FinishedAt: t0.Add(5 * time.Second),
	}
	second := jobs.Job{
		ID: "att-2", InventoryID: composite, Kind: jobs.KindBuild,
		State: jobs.StateFailed, AttemptCount: 2, Error: "second boom",
		PrevJobID: "att-1",
		StartedAt: t0.Add(10 * time.Second), FinishedAt: t0.Add(20 * time.Second),
	}
	for _, j := range []jobs.Job{first, second} {
		if err := h.JobStoreForTest().Upsert(t.Context(), j); err != nil {
			t.Fatalf("Upsert %s: %v", j.ID, err)
		}
	}
	holdJob(t, h, composite, jobs.Update{Stage: "downloading"}, jobs.WithFollowOn(second))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/partials/drawer/b/i/r", http.NoBody)
	req = chiCtxWithParams(req, "src", "b", "id", "i", "run", "r")
	w := httptest.NewRecorder()
	h.RunDrawer(w, req)

	body := w.Body.String()
	if !strings.Contains(body, "Previous attempts") {
		t.Errorf("body missing 'Previous attempts' section:\n%s", body)
	}
	if !strings.Contains(body, "First boom.") || !strings.Contains(body, "Second boom.") {
		t.Errorf("previous attempt errors missing in body:\n%s", body)
	}
	if !strings.Contains(body, "Attempt 3") {
		t.Errorf("current attempt number 3 missing in header:\n%s", body)
	}
}
