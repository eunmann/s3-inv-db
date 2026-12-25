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

func runRow(doc *goquery.Document, run string) *goquery.Selection {
	return doc.Find("#src_2finv_2f" + run)
}

// TestRuns_EachRunsFiguresAndActions: every run is listed, newest first,
// with what it held, the change since the run before it that has
// figures, and what can be done with it.
func TestRuns_EachRunsFiguresAndActions(t *testing.T) {
	doc := getRuns(t, newOverviewHandlers(t), "src/inv", "")
	if n := doc.Find("tbody tr").Length(); n != len(overviewRuns) {
		t.Fatalf("%d runs, want %d", n, len(overviewRuns))
	}
	if got := squash(doc.Find("#runs-title").Text()); got != "src / inv: runs" {
		t.Errorf("title %q", got)
	}
	for run, want := range map[string]string{
		overviewRuns[0]: "27 Oct 2026|Never loaded|not loaded|Load 27 Oct Log",
		overviewRuns[3]: "24 Oct 2026Load failed An inventory data file is missing from S3: s3://dst/src/inv/data/chunk-0001.csv.gz. The inventory may have been deleted or moved.||not loaded|Retry 24 Oct Log",
	} {
		if got := strings.Join(cells(runRow(doc, run)), "|"); got != want {
			t.Errorf("%s\n got %q\nwant %q", run, got, want)
		}
	}
	newer, older := cells(runRow(doc, overviewRuns[1])), cells(runRow(doc, overviewRuns[4]))
	if got := strings.Join(newer[:6], "|"); got != "26 Oct 2026|$0.07|+$0.05|3.00 GiB|+2.00 GiB|2" {
		t.Errorf("newer run %q", got)
	}
	if got := strings.Join(older[:6], "|"); got != "23 Oct 2026|$0.03|first|1.00 GiB|first|1" {
		t.Errorf("older run %q", got)
	}
	if newer[7] != "CompareUnload Log" || older[7] != "Unload Log" {
		t.Errorf("actions %q and %q", newer[7], older[7])
	}
	row := runRow(doc, overviewRuns[1])
	if got := row.Find("a").First().AttrOr("href", ""); got != "/browse?inventory=src%2Finv&run=2026-10-26T03-00Z" {
		t.Errorf("run opens %q", got)
	}
	if ask := row.Find("[id$=-unload]").AttrOr("hx-confirm", ""); !strings.HasPrefix(ask, "Unload the 26 Oct 2026 run?") {
		t.Errorf("unload asks %q", ask)
	}
}

// TestRuns_Log: the build log opens under its run and says how each step
// went, what ended it, in the raw error once, the attempts before it and
// where the data is.
func TestRuns_Log(t *testing.T) {
	h := newOverviewHandlers(t)
	failed := runID(overviewRuns[3])
	last := jobs.Job{
		ID: "job-last", InventoryID: failed, Kind: jobs.KindBuild, State: jobs.StateFailed, Error: missingChunkErr, PrevJobID: "job-failed", AttemptCount: 2,
		StartedAt: time.Unix(100, 0), FinishedAt: time.Unix(112, 0),
		Stages: []jobs.StageRecord{{Name: "downloading", StartedAt: time.Unix(100, 0), Duration: 12 * time.Second, Rows: 31_000, Err: missingChunkErr}},
	}
	if err := h.JobStoreForTest().Upsert(t.Context(), last); err != nil {
		t.Fatal(err)
	}
	doc := getRuns(t, h, "src/inv", "?log="+overviewRuns[3])
	log := doc.Find("#src_2finv_2f" + overviewRuns[3] + "-log-row")
	text := squash(log.Text())
	for _, want := range []string{"after 12", "31.0K objects", "failed", "Attempt ", "Manifest: src/inv/2026-10-24T03-00Z/manifest.json", "80 data files, 4.00 KiB CSV"} {
		if !strings.Contains(text, want) {
			t.Errorf("log %q lacks %q", text, want)
		}
	}
	if n := strings.Count(text, "RD3RNTQ2KIO4OQZ6"); n != 1 {
		t.Errorf("raw error appears %d times, want once", n)
	}
	toggle := doc.Find("#src_2finv_2f" + overviewRuns[3] + "-log")
	if toggle.AttrOr("aria-expanded", "") != "true" || toggle.AttrOr("href", "") != "/runs/src/inv" {
		t.Errorf("open log's link goes to %q", toggle.AttrOr("href", ""))
	}
	if got := doc.Find("#runs").AttrOr("hx-get", ""); got != "/runs/src/inv?log="+overviewRuns[3] {
		t.Errorf("a refresh asks for %q and would close the log", got)
	}
}

// A running build's log follows it and says how long the last one took.
func TestRuns_LogOfARunningBuild(t *testing.T) {
	h := newOverviewHandlers(t)
	seedInventoryRow(t, h.ManagerForTest(), "src/inv/2026-10-01T03-00Z")
	done := jobs.Job{ID: "job-done", InventoryID: "src/inv/2026-10-01T03-00Z", Kind: jobs.KindBuild, State: jobs.StateSucceeded, StartedAt: time.Unix(1000, 0), FinishedAt: time.Unix(4600, 0)}
	if err := h.JobStoreForTest().Upsert(t.Context(), done); err != nil {
		t.Fatal(err)
	}
	if err := h.ManagerForTest().Register(t.Context(), runID(overviewRuns[0]), "inv", "s3://dst/m.json"); err != nil {
		t.Fatal(err)
	}
	job := holdJob(t, h, runID(overviewRuns[0]), jobs.Update{Stage: "downloading"})
	doc := getRuns(t, h, "src/inv", "?log="+overviewRuns[0])
	log := doc.Find("#src_2finv_2f" + overviewRuns[0] + "-log-row")
	if got := log.AttrOr("data-job-id", ""); got != string(job.ID) {
		t.Errorf("log follows job %q, want %q", got, job.ID)
	}
	if text := squash(log.Text()); !strings.Contains(text, "Running for") || !strings.Contains(text, "This inventory's last build took") {
		t.Errorf("log %q", text)
	}
	if log.Find("[data-deadline]").Length() != 1 {
		t.Error("no time left shown")
	}
}

// TestRuns_OlderRunsFolded: only the newest runs are listed until asked,
// but never without a loaded one.
func TestRuns_OlderRunsFolded(t *testing.T) {
	const total = 60
	list := make([]inventory.Inventory, 0, total)
	for i := range total {
		list = append(list, invRun("src", "inv", time.Date(2026, 6, 1, 3, 0, 0, 0, time.UTC).AddDate(0, 0, -i).Format("2006-01-02T15-04Z")))
	}
	oldest := &list[total-1]
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	registerCostIndex(t, mgr, oldest.CompositeID(), []costObj{{"a/x", 1, tiers.Standard}})
	h := newWiredHandlers(t, mgr, handlers.WithDiscoverer(&fakeDiscoverer{listResp: list, bucket: "dst"}), handlers.WithLoader(&fakeBuilder{}))
	doc := getRuns(t, h, "src/inv", "")
	if n := doc.Find("tbody tr").Length(); n != 51 || runRow(doc, oldest.Run).Length() != 1 {
		t.Errorf("%d runs shown (the loaded one: %d), want the newest 50 and the loaded one", n, runRow(doc, oldest.Run).Length())
	}
	if got := squash(doc.Find("#runs-all").Text()); got != "Show 9 older runs" {
		t.Errorf("link says %q", got)
	}
	if n := getRuns(t, h, "src/inv", "?all=1").Find("tbody tr").Length(); n != total {
		t.Errorf("%d runs with all=1, want %d", n, total)
	}
}

// TestRuns_TermsSayWhatLoadsAndStays pins the line beside the title to
// the inventory's policy.
func TestRuns_TermsSayWhatLoadsAndStays(t *testing.T) {
	for _, tc := range []struct {
		policy inventory.Policy
		on     bool
		want   string
	}{
		{inventory.Policy{AutoLoad: true, Keep: 3}, true, "New runs load by themselves; the newest 3 stay loaded."},
		{inventory.Policy{AutoLoad: true, Keep: 1}, true, "New runs load by themselves; the newest stays loaded."},
		{inventory.Policy{AutoLoad: false}, true, "New runs are loaded by hand."},
		{inventory.Policy{AutoLoad: true}, false, "New runs are loaded by hand."},
	} {
		h := newOverviewHandlersAt(t, "", []handlers.Option{handlers.WithAutoLoad(tc.on), handlers.WithPolicies(inventory.Policies{Default: tc.policy})})
		if got := squash(getRuns(t, h, "src/inv", "").Find("#runs .h .m").Text()); got != "CSV. "+tc.want {
			t.Errorf("%+v, running %v: %q, want %q", tc.policy, tc.on, got, tc.want)
		}
	}
}

// A run too large for what is left of the disk budget can't be loaded,
// and the row says so.
func TestRuns_NoRoomInTheBudget(t *testing.T) {
	big := invRun("src", "inv", "2026-10-27T03-00Z")
	big.TotalBytes = 100 * gib
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	full := inventory.WithFit(func(_ inventory.ID, estimate uint64) (inventory.LoadFit, error) {
		return inventory.LoadFit{NeedBytes: estimate, FreeBytes: gib}, nil
	})
	disc := inventory.NewDiscovery(mgr, inventory.WithBackend(&fakeDiscoverer{listResp: []inventory.Inventory{big}, bucket: "dst"}, &fakeBuilder{}), full)
	h := newWiredHandlers(t, mgr, handlers.WithDiscovery(disc))
	for page, row := range map[string]*goquery.Selection{
		"runs": runRow(getRuns(t, h, "src/inv", ""), big.Run), "overview": getOverview(t, h).Find("#ov-src_2finv"),
	} {
		if text := squash(row.Text()); !strings.Contains(text, "Not enough index disk: needs about") || !strings.Contains(text, "1.00 GiB free") {
			t.Errorf("%s: row %q", page, text)
		}
		if _, off := row.Find("[id$=-load]").Attr("disabled"); !off {
			t.Errorf("%s: the load button isn't disabled", page)
		}
	}
}

func TestRuns_UnknownInventory(t *testing.T) {
	w := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/runs/src/nope", http.NoBody)
	newOverviewHandlers(t).RunsPage(w, chiCtxWithParams(req, "src", "src", "name", "nope"))
	if w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), "No such inventory") {
		t.Errorf("status %d: %.200s", w.Code, w.Body)
	}
}

// TestRuns_RefreshReadsTheSnapshot: refreshing the runs reads the cached
// listing instead of listing S3.
func TestRuns_RefreshReadsTheSnapshot(t *testing.T) {
	const run = "2026-05-13T03-00Z"
	fake := &fakeDiscoverer{bucket: "dst", listResp: []inventory.Inventory{invRun("b", "i", run)}}
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	disc := inventory.NewDiscovery(mgr, inventory.WithBackend(fake, &fakeBuilder{}))
	if err := disc.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	h := newWiredHandlers(t, mgr, handlers.WithDiscovery(disc), handlers.WithAutoLoad(true), handlers.WithPolicies(inventory.Policies{Default: inventory.Policy{AutoLoad: true}}))
	failAutoLoad(t, h, inventory.ID("b/i/"+run), "boom", time.Now(), time.Time{})
	for range 5 {
		if body := runsHTML(t, h, "b/i", ""); !strings.Contains(body, "1 automatic load failed") {
			t.Fatalf("row lacks the catalog's live state: %q", body)
		}
	}
	if finds, lists := fake.findCalls.Load(), fake.listCalls.Load(); finds != 0 || lists != 1 {
		t.Errorf("%d finds and %d listings, want 0 and 1 (the explicit Refresh)", finds, lists)
	}
}

// A run's figures outlive its index: the history needs them.
func TestRuns_UnloadedRunKeepsItsFigures(t *testing.T) {
	h := newOverviewHandlers(t)
	id := runID(overviewRuns[4])
	w := httptest.NewRecorder()
	h.UnloadDiscoveredRun(w, chiCtxWithParams(httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/x", http.NoBody), "src", "src", "id", "inv", "run", overviewRuns[4]))
	if w.Code >= http.StatusMultipleChoices {
		t.Fatalf("unload: %d %s", w.Code, w.Body)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		if info, _ := h.ManagerForTest().Get(id); info.State == inventory.StateNotLoaded {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("never unloaded")
		}
	}
	doc := getRuns(t, h, "src/inv", "")
	got := cells(runRow(doc, overviewRuns[4]))
	if want := "23 Oct 2026Unloaded by hand; it doesn't load by itself again|$0.03|first|1.00 GiB|first|1|not loaded|Load 23 Oct Log"; strings.Join(got, "|") != want {
		t.Errorf("unloaded run\n got %q\nwant %q", strings.Join(got, "|"), want)
	}
	if got := cells(runRow(doc, overviewRuns[1]))[4]; got != "+2.00 GiB" {
		t.Errorf("change since the unloaded run %q", got)
	}
}

// TestBrowseNote: what Browse says about the runs it doesn't show.
func TestBrowseNote(t *testing.T) {
	h := newOverviewHandlers(t)
	note := func(query string) string {
		t.Helper()
		w := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/partials/browse/note/src/inv?"+query, http.NoBody)
		h.BrowseNotePartial(w, chiCtxWithParams(req, "src", "src", "name", "inv"))
		if w.Code != http.StatusOK {
			t.Fatalf("%s: status %d", query, w.Code)
		}

		return squash(parseHTMLFragment(t, w.Body.String()).Find("#run-note").Text())
	}
	newest, older, failed := overviewRuns[1], overviewRuns[4], overviewRuns[3]
	for _, tc := range []struct{ name, query, want string }{
		{"a newer run isn't loaded", "latest=true&shown=" + newest, "The 27 Oct run isn't loaded. Load 27 Oct"},
		{"a run picked by name", "shown=" + newest, ""},
		{"a run in between failed", "shown=" + newest + "&since=" + older, "The 24 Oct run failed to load. An inventory data file is missing from S3: s3://dst/src/inv/data/chunk-0001.csv.gz. The inventory may have been deleted or moved. Changes are since 23 Oct. Retry 24 Oct Log"},
		{"a newer run was loaded since", "latest=true&shown=" + older, "The 26 Oct run is loaded. Show it"},
		{"the run shown was unloaded", "shown=" + failed, "The run shown was unloaded. Show the newest loaded run"},
	} {
		if got := note(tc.query); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
	if err := h.ManagerForTest().Register(t.Context(), runID(overviewRuns[0]), "inv", "s3://dst/m.json"); err != nil {
		t.Fatal(err)
	}
	holdJob(t, h, runID(overviewRuns[0]), jobs.Update{Stage: "downloading"})
	if got := note("latest=true&shown=" + newest); !strings.HasPrefix(got, "Loading the 27 Oct run: ") {
		t.Errorf("a newer run is loading: %q", got)
	}
}

// Two runs of one day are told apart by their time.
func TestRuns_SameDayShowsTheTime(t *testing.T) {
	list := []inventory.Inventory{invRun("src", "inv", "2026-10-27T15-30Z"), invRun("src", "inv", "2026-10-27T03-00Z"), invRun("src", "inv", "2026-10-26T03-00Z")}
	doc := getRuns(t, newDiscoveredHandlers(t, &fakeDiscoverer{listResp: list, bucket: "dst"}, &fakeBuilder{}), "src/inv", "")
	var got []string
	doc.Find("tbody td.n span").Each(func(_ int, s *goquery.Selection) { got = append(got, squash(s.Text())) })
	if want := []string{"27 Oct 2026 15:30", "27 Oct 2026 03:00", "26 Oct 2026"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("runs %q, want %q", got, want)
	}
}
