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
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

var errListDenied = errors.New("operation error S3: ListObjectsV2, StatusCode: 403, HostID: SECRETHOST, AccessDenied")

// A failed listing is said on both pages, with when and why, and never
// reads as there being no inventories. The raw error stays in the log.
func TestListingFailure_ShownWithTimeAndReason(t *testing.T) {
	h := newDiscoveredHandlers(t, &fakeDiscoverer{
		listErr: errListDenied, bucket: "dst",
	}, &fakeBuilder{})
	for path, page := range map[string]http.HandlerFunc{"/": h.Dashboard, "/inventories": h.InventoriesPage} {
		w := httptest.NewRecorder()
		page(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))
		text := squash(parseHTML(t, w.Body.String()).Find("#main-content").Text())
		for _, want := range []string{"S3 couldn't be listed at ", " UTC. Access denied. Check the server's S3 permissions."} {
			if !strings.Contains(text, want) {
				t.Errorf("%s: no %q in %q", path, want, text)
			}
		}
		for _, bad := range []string{"No inventories discovered", "Nothing discovered yet", "SECRETHOST"} {
			if strings.Contains(text, bad) {
				t.Errorf("%s says %q", path, bad)
			}
		}
	}
}

// What S3 couldn't list is said where it is missing, and never counts
// as a run.
func TestInventoriesPage_DiscoveryErrors(t *testing.T) {
	const denied = "AccessDenied: no"
	good := inventory.Inventory{SourceBucket: "src", Name: "inv", Run: "2026-01-02T03-00Z", ManifestKey: "k/manifest.json"}
	badRun := inventory.Inventory{SourceBucket: "src", Name: "inv", Run: "2026-01-03T03-00Z", Error: "failed to read manifest"}
	h := newDiscoveredHandlers(t, &fakeDiscoverer{listResp: []inventory.Inventory{
		good, badRun,
		{SourceBucket: "src", Name: "locked", Error: denied},
		{SourceBucket: "closed", Error: denied},
	}, bucket: "dst"}, &fakeBuilder{})
	w := httptest.NewRecorder()
	h.InventoriesPage(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/inventories", http.NoBody))
	doc := parseHTML(t, w.Body.String())
	for sel, want := range map[string]string{
		"[data-listing-notice]":                       "The inventories of closed couldn't be listed.",
		`[data-run-group="src/locked"]`:               "This inventory's runs couldn't be listed. Access denied.",
		"#discovered-row-src-inv-2026-01-03T03-00Z":   "Its manifest can't be read.",
		`section[aria-labelledby="grp-src_2flocked"]`: "0 runs",
		`section[aria-labelledby="grp-src_2finv"]`:    "2 runs",
	} {
		if got := squash(doc.Find(sel).Text()); !strings.Contains(got, want) {
			t.Errorf("%s: no %q in %q", sel, want, got)
		}
	}
	if n := doc.Find("[data-run-group]").Length(); n != 2 {
		t.Errorf("%d groups, want 2", n)
	}
}

// A loaded run that S3 dropped stays usable: it is marked, can be
// unloaded with a warning, and offers no Load.
func TestInventoriesPage_RunNoLongerInS3(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	registerCostIndex(t, mgr, "src/inv/2026-01-01T03-00Z", []costObj{{"a/x", 1, tiers.Standard}})
	h := newWiredHandlers(t, mgr, handlers.WithDiscoverer(&fakeDiscoverer{bucket: "dst"}), handlers.WithLoader(&fakeBuilder{}))
	w := httptest.NewRecorder()
	h.InventoriesPage(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/inventories", http.NoBody))
	row := parseHTML(t, w.Body.String()).Find("#discovered-row-src-inv-2026-01-01T03-00Z")
	if !strings.Contains(row.Text(), "No longer in S3") || row.Find(`a[href^="/browse"]`).Length() != 1 {
		t.Errorf("row %q", squash(row.Text()))
	}
	if ask := row.Find("[id$=-unload]").AttrOr("hx-confirm", ""); !strings.Contains(ask, "can't be loaded again") {
		t.Errorf("unload asks %q", ask)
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

// The retention box starts at the server's own default and takes any
// stored value; times on the page name their zone.
func TestInventoriesPage_RetentionBox(t *testing.T) {
	list := []inventory.Inventory{{SourceBucket: "src", Name: "many", Run: "2026-01-01T03-00Z"}, {SourceBucket: "src", Name: "new", Run: "2026-01-01T03-00Z"}}
	h, configs := newWiredHandlersWithConfigs(t, nil,
		handlers.WithDiscoverer(&fakeDiscoverer{listResp: list, bucket: "dst"}), handlers.WithLoader(&fakeBuilder{}), handlers.WithAutoLoad(true))
	if err := configs.Upsert(t.Context(), inventory.Config{Source: "src", Name: "many", RetentionCount: 50}); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.InventoriesPage(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/inventories", http.NoBody))
	doc := parseHTML(t, w.Body.String())
	for id, want := range map[string]string{"many": "50", "new": "2"} {
		box := doc.Find("#retention-src_2f" + id)
		if _, limited := box.Attr("max"); limited || box.AttrOr("value", "") != want {
			t.Errorf("%s: value %q, want %s and no max", id, box.AttrOr("value", ""), want)
		}
	}
	if got := templates.Timestamp(time.Date(2025, 12, 31, 23, 5, 0, 0, time.FixedZone("x", -3600))); got != "Jan 1, 2026 00:05 UTC" {
		t.Errorf("timestamp %q", got)
	}
}
