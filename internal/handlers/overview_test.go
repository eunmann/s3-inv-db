package handlers_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/PuerkitoBio/goquery"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

func invRun(source, name, run string) inventory.Inventory {
	return inventory.Inventory{SourceBucket: source, Name: name, Run: run, ManifestKey: source + "/" + name + "/" + run + "/manifest.json", FileFormat: "CSV"}
}

// cells are a row's cells as they read, without its hidden parts.
func cells(row *goquery.Selection) []string {
	return row.Find("td").Map(func(_ int, td *goquery.Selection) string { return squash(visibleText(td)) })
}

// TestOverview_OneRowPerInventory: the most expensive inventory comes
// first and those with nothing loaded last; a row has its newest loaded
// run's figures, their change since the run before, and what became of
// its newest run; the total counts each bucket once.
func TestOverview_OneRowPerInventory(t *testing.T) {
	h := newOverviewHandlers(t,
		extraRun{invRun("logs", "daily", "2026-10-20T03-00Z"), []costObj{{"a", 9 * gib, tiers.Standard}, {"b", gib, tiers.GlacierFR}}},
		extraRun{invRun("logs", "weekly", "2026-10-19T03-00Z"), []costObj{{"a", 9 * gib, tiers.Standard}}},
		extraRun{inv: invRun("new", "weekly", "2026-10-21T03-00Z")},
	)
	doc := getOverview(t, h)
	var ids []string
	doc.Find("tbody tr").Each(func(_ int, tr *goquery.Selection) { ids = append(ids, tr.AttrOr("id", "")) })
	if got, want := strings.Join(ids, " "), "ov-logs_2fdaily ov-logs_2fweekly ov-src_2finv ov-new_2fweekly"; got != want {
		t.Fatalf("rows %s, want %s", got, want)
	}

	got := cells(doc.Find("#ov-src_2finv"))
	if want := []string{"src / invThe 27 Oct run isn't loaded", "$0.07", "+$0.05", "3.00 GiB", "+2.00 GiB", "2", "Standard 100%"}; strings.Join(got[:7], "|") != strings.Join(want, "|") {
		t.Errorf("row %q, want %q", got[:7], want)
	}
	if !strings.HasPrefix(got[7], "Load 27 Oct") || !strings.HasSuffix(got[7], "6 runs") {
		t.Errorf("actions %q", got[7])
	}
	if href := doc.Find("#ov-src_2finv-browse").AttrOr("href", ""); href != "/browse?inventory=src%2Finv" {
		t.Errorf("row opens %q", href)
	}
	if href := doc.Find("#ov-src_2finv-runs").AttrOr("href", ""); href != "/runs/src/inv" {
		t.Errorf("runs link %q", href)
	}
	load := doc.Find("#src_2finv_2f2026-10-27T03-00Z-load")
	if load.AttrOr("hx-post", "") != "/partials/discovered/src/inv/2026-10-27T03-00Z/load" || load.AttrOr("hx-disabled-elt", "") != "this" {
		t.Errorf("load button posts to %q", load.AttrOr("hx-post", ""))
	}
	if got := cells(doc.Find("#ov-src_2finv").Parent().Find("#ov-logs_2fweekly"))[2]; got != "" {
		t.Errorf("an inventory's only run shows the change %q", got)
	}

	hero := squash(visibleText(doc.Find(".hero")))
	for _, want := range []string{"13.00 GiB", "+2.00 GiB", "since the runs before", "3 buckets, 4 inventories"} {
		if !strings.Contains(hero, want) {
			t.Errorf("total %q lacks %q", hero, want)
		}
	}
	if doc.Find("tbody .big").Length() == 0 {
		t.Error("no change stands out")
	}
}

// TestOverview_RunStates: a row says how its newest run is doing and
// offers what can be done about it.
func TestOverview_RunStates(t *testing.T) {
	const run = "2026-10-21T03-00Z"
	id := inventory.ID("b/i/" + run)
	for _, tc := range []struct {
		name       string
		job        *jobs.Job
		live       *jobs.Update
		want       []string
		button     string
		wantBar    bool
		wantLogged bool
	}{
		{name: "never built", want: []string{"The 21 Oct run isn't loaded"}, button: "Load 21 Oct"},
		{name: "running", live: &jobs.Update{Stage: "finalizing", Step: "Ordering rows by depth", StageDone: 1, StageTotal: 2}, want: []string{"Loading the 21 Oct run:", "Finalizing · Ordering rows by depth · 50%"}, button: "Cancel", wantBar: true},
		{name: "failed", job: &jobs.Job{State: jobs.StateFailed, Error: missingChunkErr}, want: []string{"The 21 Oct run: Load failed An inventory data file is missing from S3"}, button: "Retry 21 Oct", wantLogged: true},
		{name: "stopped by a shutdown", job: &jobs.Job{State: jobs.StateAborted, Error: "interrupted: the server shut down"}, want: []string{"Interrupted by a server restart."}, button: "Retry 21 Oct", wantLogged: true},
		{name: "cancelled", job: &jobs.Job{State: jobs.StateCancelled}, want: []string{"Loading the 21 Oct run was cancelled"}, button: "Load 21 Oct"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDiscoveredHandlers(t, &fakeDiscoverer{listResp: []inventory.Inventory{invRun("b", "i", run)}, bucket: "dst"}, &fakeBuilder{})
			if tc.job != nil || tc.live != nil {
				seedInventoryRow(t, h.ManagerForTest(), id)
			}
			if tc.job != nil {
				tc.job.ID, tc.job.InventoryID, tc.job.Kind = "j1", id, jobs.KindBuild
				if err := h.JobStoreForTest().Upsert(t.Context(), *tc.job); err != nil {
					t.Fatal(err)
				}
			}
			if tc.live != nil {
				holdJob(t, h, id, *tc.live)
			}
			row := getOverview(t, h).Find("#ov-b_2fi")
			text := squash(row.Text())
			for _, want := range tc.want {
				if !strings.Contains(text, want) {
					t.Errorf("row %q lacks %q", text, want)
				}
			}
			if got := squash(row.Find("button").Text()); got != tc.button {
				t.Errorf("button %q, want %q", got, tc.button)
			}
			if got := row.Find("[data-live-bar]").Length() == 1; got != tc.wantBar {
				t.Errorf("progress bar = %v, want %v", got, tc.wantBar)
			}
			if got := row.Find(`a[href="/runs/b/i?log=`+run+`"]`).Length() == 1; got != tc.wantLogged {
				t.Errorf("log link = %v, want %v", got, tc.wantLogged)
			}
		})
	}
}

// Without a source there is nothing to load or refresh, only what was
// registered by hand.
func TestOverview_WithoutASource(t *testing.T) {
	if text := getOverview(t, newWiredHandlers(t, nil)).Find("#overview").Text(); !strings.Contains(text, "-s3-source") {
		t.Errorf("empty overview %q doesn't say how to list inventories", squash(text))
	}
	doc := getOverview(t, newWiredHandlers(t, loadCostIndex(t, "mine", []costObj{{"a/x", gib, tiers.Standard}})))
	row := doc.Find("tbody tr")
	if got := cells(row); len(got) != 8 || got[0] != "n" || got[3] != "1.00 GiB" {
		t.Errorf("row %q", got)
	}
	if href := row.Find("a").AttrOr("href", ""); href != "/browse?inventory=mine" {
		t.Errorf("row opens %q", href)
	}
	if doc.Find("button#refresh").Length() != 0 {
		t.Error("offers to refresh without a source")
	}
}

// The overview refreshes itself with its content alone.
func TestOverview_RefreshIsItsContent(t *testing.T) {
	h := newOverviewHandlers(t)
	w := httptest.NewRecorder()
	h.Overview(w, newHXRequest(t, http.MethodGet, "/"))
	if body := w.Body.String(); !strings.HasPrefix(body, `<div id="overview"`) || strings.Contains(body, "<title>") {
		t.Errorf("refresh starts %.80q", body)
	}
}

// Showing the overview must not count as using a run: it isn't what an
// idle run is kept for.
func TestOverview_ReadsTotalsWithoutTouchingRuns(t *testing.T) {
	h := newOverviewHandlers(t)
	before, _ := h.ManagerForTest().Get(runID(overviewRuns[1]))
	time.Sleep(2 * time.Millisecond)
	getOverview(t, h)
	if after, _ := h.ManagerForTest().Get(runID(overviewRuns[1])); !after.LastAccessedAt.Equal(before.LastAccessedAt) {
		t.Errorf("last access moved from %s to %s", before.LastAccessedAt, after.LastAccessedAt)
	}
}

// BenchmarkOverview renders 200 inventories of 10 runs each, every run
// with two past jobs: the per-run lookups dominate it.
func BenchmarkOverview(b *testing.B) {
	const configs, runs = 200, 10
	list := make([]inventory.Inventory, 0, configs*runs)
	for c := range configs {
		for r := range runs {
			list = append(list, invRun("src", fmt.Sprintf("inv%03d", c), time.Date(2026, 1, runs-r, 3, 0, 0, 0, time.UTC).Format("2006-01-02T15-04Z")))
		}
	}
	mgr := inventory.NewCatalog(nil)
	b.Cleanup(func() { _ = mgr.Close() })
	h := newWiredHandlers(b, mgr,
		handlers.WithDiscoverer(&fakeDiscoverer{listResp: list, bucket: "dst"}),
		handlers.WithLoader(&fakeBuilder{}))
	store := h.JobStoreForTest()
	for i := range list {
		inv := &list[i]
		if err := mgr.Register(b.Context(), inv.CompositeID(), inv.Name, b.TempDir()); err != nil {
			b.Fatal(err)
		}
		for k := range 2 {
			j := jobs.Job{
				ID: jobs.ID(fmt.Sprintf("job-%d-%d", i, k)), InventoryID: inv.CompositeID(),
				Kind: jobs.KindBuild, State: jobs.StateSucceeded,
				StartedAt: time.Unix(int64(1000+k), 0), FinishedAt: time.Unix(int64(2000+k), 0),
			}
			if err := store.Upsert(b.Context(), j); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		w := httptest.NewRecorder()
		h.Overview(w, httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/", http.NoBody))
		if w.Code != http.StatusOK {
			b.Fatalf("status %d", w.Code)
		}
	}
}

// TestOverview_TotalWithUnknownCost: the total costs what is known, says
// what it leaves out, and what a change is since where there is one.
func TestOverview_TotalWithUnknownCost(t *testing.T) {
	for before, want := range map[uint64]string{
		100: "200.00 GiB 2 buckets",
		80:  "200.00 GiB +20.00 GiB changes since the runs before 2 buckets",
	} {
		mgr := inventory.NewCatalog(nil)
		t.Cleanup(func() { _ = mgr.Close() })
		for id, run := range map[inventory.ID]struct {
			gibs    uint64
			classes bool
		}{
			"a/inv/2026-10-02T00-00Z": {100, true},
			"b/inv/2026-10-01T00-00Z": {before, false},
			"b/inv/2026-10-02T00-00Z": {100, false},
		} {
			dir := buildTestIndex(t, []costObj{{"x", run.gibs * gib, tiers.Standard}}, run.classes)
			if err := mgr.Hydrate(t.Context(), inventory.Info{ID: id, State: inventory.StateLoaded}, dir); err != nil {
				t.Fatal(err)
			}
		}
		got := squash(visibleText(getOverview(t, newWiredHandlers(t, mgr)).Find(".hero")))
		if want = "$2.30 est./mo without 1 inventory whose cost is unknown " + want; !strings.HasPrefix(got, want) {
			t.Errorf("total %q, want %q", got, want)
		}
	}
}
