package handlers_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

var errListDenied = errors.New("operation error S3: ListObjectsV2, StatusCode: 403, HostID: SECRETHOST, AccessDenied")

// A failed listing is said on the overview, with when and why, and never
// reads as there being no inventories. The raw error stays in the log.
func TestListingFailure_ShownWithTimeAndReason(t *testing.T) {
	h := newDiscoveredHandlers(t, &fakeDiscoverer{
		listErr: errListDenied, bucket: "dst",
	}, &fakeBuilder{})
	{
		const path = "/"
		text := squash(getOverview(t, h).Find("#main-content").Text())
		for _, want := range []string{"S3 couldn't be listed at ", " UTC. Access denied. Check the server's S3 permissions."} {
			if !strings.Contains(text, want) {
				t.Errorf("%s: no %q in %q", path, want, text)
			}
		}
		for _, bad := range []string{"No inventories found", "SECRETHOST"} {
			if strings.Contains(text, bad) {
				t.Errorf("%s says %q", path, bad)
			}
		}
	}
}

// What S3 couldn't list is said where it is missing, and never counts
// as a run.
func TestOverview_DiscoveryErrors(t *testing.T) {
	const denied = "AccessDenied: no"
	good := inventory.Inventory{SourceBucket: "src", Name: "inv", Run: "2026-01-02T03-00Z", ManifestKey: "k/manifest.json"}
	badRun := inventory.Inventory{SourceBucket: "src", Name: "inv", Run: "2026-01-03T03-00Z", Error: "failed to read manifest"}
	h := newDiscoveredHandlers(t, &fakeDiscoverer{listResp: []inventory.Inventory{
		badRun, good,
		{SourceBucket: "src", Name: "locked", Error: denied},
		{SourceBucket: "closed", Error: denied},
	}, bucket: "dst"}, &fakeBuilder{})
	doc := getOverview(t, h)
	for sel, want := range map[string]string{
		"[data-listing-notice]": "The inventories of closed couldn't be listed.",
		"#ov-src_2flocked":      "Not listed Access denied.",
		"#ov-src_2finv":         "Its manifest can't be read.",
		"#ov-src_2finv-runs":    "2 runs",
		"#ov-src_2flocked-runs": "0 runs",
	} {
		if got := squash(doc.Find(sel).Text()); !strings.Contains(got, want) {
			t.Errorf("%s: no %q in %q", sel, want, got)
		}
	}
	if n := doc.Find("tbody tr").Length(); n != 2 {
		t.Errorf("%d inventories, want 2", n)
	}
	if got := squash(getRuns(t, h, "src/locked", "").Find("#runs").Text()); !strings.Contains(got, "The runs of this inventory couldn't be listed. Access denied.") {
		t.Errorf("runs page: %q", got)
	}
}

// A loaded run that S3 dropped stays usable: it is marked, can be
// unloaded with a warning, and offers no Load.
func TestRuns_RunNoLongerInS3(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	registerCostIndex(t, mgr, "src/inv/2026-01-01T03-00Z", []costObj{{"a/x", 1, tiers.Standard}})
	h := newWiredHandlers(t, mgr, handlers.WithDiscoverer(&fakeDiscoverer{bucket: "dst"}), handlers.WithLoader(&fakeBuilder{}))
	row := getRuns(t, h, "src/inv", "").Find("#src_2finv_2f2026-01-01T03-00Z")
	if !strings.Contains(row.Text(), "No longer in S3") || row.Find(`a[href^="/browse"]`).Length() != 1 {
		t.Errorf("row %q", squash(row.Text()))
	}
	if ask := row.Find("[id$=-unload]").AttrOr("hx-confirm", ""); !strings.Contains(ask, "can't be loaded again") {
		t.Errorf("unload asks %q", ask)
	}
	if row.Find("[id$=-load]").Length() != 0 {
		t.Error("offers to load a run S3 dropped")
	}
}

// Load on a run whose last build failed continues its attempts, from
// whichever page it is clicked.
func TestLoadDiscoveredRun_FollowsFailedAttempt(t *testing.T) {
	disc := inventory.Inventory{SourceBucket: "b", Name: "i", Run: "2026-05-13T03-00Z", ManifestKey: "k/manifest.json"}
	h := newDiscoveredHandlers(t, &fakeDiscoverer{findResp: disc, bucket: "dst"}, &slowBuilder{delay: 5 * time.Second})
	seedInventoryRow(t, h.ManagerForTest(), disc.CompositeID())
	prev := jobs.Job{ID: "j-prev", InventoryID: disc.CompositeID(), Kind: jobs.KindBuild, State: jobs.StateCancelled, AttemptCount: 1, StartedAt: time.Unix(1, 0)}
	if err := h.JobStoreForTest().Upsert(t.Context(), prev); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/partials/discovered/b/i/"+disc.Run+"/load", http.NoBody)
	w := httptest.NewRecorder()
	h.LoadDiscoveredRun(w, chiCtxWithParams(req, "src", "b", "id", "i", "run", disc.Run))
	if w.Code != http.StatusAccepted {
		t.Fatalf("status %d", w.Code)
	}
	job := waitForJobInState(t, h.JobStoreForTest(), disc.CompositeID(), jobs.StateRunning)
	if job.PrevJobID != prev.ID || job.AttemptCount != 2 {
		t.Errorf("attempt %d after %q, want 2 after %q", job.AttemptCount, job.PrevJobID, prev.ID)
	}
}
