package handlers_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/PuerkitoBio/goquery"
	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

func getBrowse(t *testing.T, h *handlers.Handlers, query string) *goquery.Document {
	t.Helper()
	w := httptest.NewRecorder()
	h.BrowsePage(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/browse?"+query, http.NoBody))
	if w.Code != http.StatusOK {
		t.Fatalf("browse %s: status %d: %s", query, w.Code, w.Body)
	}

	return parseHTML(t, w.Body.String())
}

// table is each body row of sel as its cells joined by "|".
func table(doc *goquery.Document, sel string) []string {
	return doc.Find(sel + " tbody tr").Map(func(_ int, tr *goquery.Selection) string { return strings.Join(cells(tr), "|") })
}

func wantRows(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("%s\n got %q\nwant %q", what, got, want)
	}
}

// TestBrowse_WhereTheSpaceIsAndWhatChanged: the panels list prefixes at
// any depth whose rows add up to the level, and the children show what
// each one changed by.
func TestBrowse_WhereTheSpaceIsAndWhatChanged(t *testing.T) {
	h := newVersionedHandlers(t)
	doc := getBrowse(t, h, "inventory=src%2Finv")
	wantRows(t, "space", table(doc, "#space"),
		"data/raw/2025/|58.8%|50.00 GiB", "data/raw/2026/|35.3%|30.00 GiB", "data/logs/|5.9%|5.00 GiB")
	wantRows(t, "changes", table(doc, "#changes"),
		"data/raw/2026/ new|+30.00 GiB|+$0.69/mo", "tmp/ gone|−20.00 GiB|−$0.46/mo", "everything else|0|−$0.10/mo")
	wantRows(t, "children", table(doc, "#children"),
		"data/|85.00 GiB|100%|+30.00 GiB|$1.86|+$0.60|4")
	if got := squash(doc.Find("#changes-title").Text()); got != "What changed since 1 Oct" {
		t.Errorf("changes title %q", got)
	}
	if doc.Find(`#changes a:contains("tmp/")`).Length() != 0 {
		t.Error("a prefix the run lacks is linked")
	}
	want := handlersCompareLink(spaceOlder, spaceNewer)
	if got := doc.Find("#changes .foot a").AttrOr("href", ""); got != want {
		t.Errorf("compare link %q, want %q", got, want)
	}
	if got := doc.Find(`#space a`).First().AttrOr("href", ""); got != "/browse?inventory=src%2Finv&prefix=data%2Fraw%2F2025%2F" {
		t.Errorf("space row opens %q", got)
	}
	if hero := squash(visibleText(doc.Find(".hero .t"))); !strings.Contains(hero, "85.00 GiB +10.00 GiB") || !strings.Contains(hero, "changes since 1 Oct") {
		t.Errorf("totals %q", hero)
	}

	doc = getBrowse(t, h, "inventory=src%2Finv&since=none")
	if doc.Find("#changes").Length() != 0 || strings.Contains(doc.Find("#children").Text(), "Change") {
		t.Error("shows changes with nothing to compare with")
	}
	doc = getBrowse(t, h, "inventory=src%2Finv&prefix=data%2Flogs%2F")
	if doc.Find("#space").Length() != 0 {
		t.Error("a leaf says where its space is")
	}
}

func handlersCompareLink(from, to string) string {
	return "/compare?from=" + strings.ReplaceAll(from, "/", "%2F") + "&to=" + strings.ReplaceAll(to, "/", "%2F")
}

// TestBrowse_EvenlySpread: a list that explains little isn't shown; the
// panel says how the space is spread instead, and a level whose rows are
// its children has no panel at all.
func TestBrowse_EvenlySpread(t *testing.T) {
	const id = "src/inv/2026-10-01T00-00Z"
	objs := make([]costObj, 0, 1000)
	for i := range 1000 {
		objs = append(objs, costObj{fmt.Sprintf("t%04d/sub/x", i), 1 << 20, tiers.Standard})
	}
	doc := getBrowse(t, newWiredHandlers(t, loadCostIndex(t, id, objs)), "inventory=src%2Finv")
	if got := squash(doc.Find("#space .foot").Text()); got != "No prefix stands out: the largest of 1,000 children holds 0.1%." {
		t.Errorf("panel %q", got)
	}
	if n := doc.Find("#space table").Length(); n != 0 {
		t.Error("an arbitrary list is shown")
	}
	doc = getBrowse(t, newWiredHandlers(t, loadCostIndex(t, id, []costObj{{"a/x", 3, tiers.Standard}, {"b/x", 2, tiers.Standard}})), "inventory=src%2Finv")
	if doc.Find("#space").Length() != 0 {
		t.Error("the panel repeats the children")
	}
}

// TestBrowse_SortByChange: every child of either run by how it changed,
// growth first and shrinkage last, those only the older run has among
// them.
func TestBrowse_SortByChange(t *testing.T) {
	const older, newer = "src/inv/2026-10-01T00-00Z", "src/inv/2026-10-02T00-00Z"
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	registerCostIndex(t, mgr, older, []costObj{{"grew/x", gib, tiers.Standard}, {"gone/x", 2 * gib, tiers.Standard}, {"same/x", 9 * gib, tiers.Standard}, {"moved/x", 4 * gib, tiers.Standard}})
	registerCostIndex(t, mgr, newer, []costObj{{"grew/x", 5 * gib, tiers.Standard}, {"new/x", 3 * gib, tiers.Standard}, {"same/x", 9 * gib, tiers.Standard}, {"moved/x", 4 * gib, tiers.DeepArchive}})
	h := newWiredHandlers(t, mgr)
	names := func(query string) string {
		t.Helper()
		doc := getBrowse(t, h, "inventory=src%2Finv&"+query)

		return strings.Join(doc.Find("#children td.n").Map(func(_ int, s *goquery.Selection) string { return squash(s.Text()) }), " ")
	}
	for query, want := range map[string]string{
		"sort=size_change":              "grew/ new/ new moved/ same/ gone/ gone",
		"sort=size_change&dir=asc":      "gone/ gone moved/ same/ new/ new grew/",
		"sort=cost_change":              "grew/ new/ new same/ gone/ gone moved/",
		"sort=size":                     "same/ grew/ moved/ new/ new",
		"sort=size_change&since=none":   "same/ grew/ moved/ new/",
		"sort=size_change&page_size=2":  "grew/ new/ new",
		"sort=size_change&prefix=grew/": "objects directly here",
	} {
		if got := names(query); got != want {
			t.Errorf("%s: %q, want %q", query, got, want)
		}
	}
	gone := getBrowse(t, h, "inventory=src%2Finv&sort=size_change").Find(`#children tr:contains("gone/")`)
	if got := strings.Join(cells(gone), "|"); got != "gone/ gone|—|—|−2.00 GiB|—|−$0.05|—" || gone.Find("a").Length() != 0 {
		t.Errorf("a child the run lacks: %q", got)
	}
}

// TestBrowse_ChildrenAlone: sorting and paging fetch only the children.
func TestBrowse_ChildrenAlone(t *testing.T) {
	req := newHXRequest(t, http.MethodGet, "/browse?inventory=src%2Finv&prefix=data%2F&sort=segment")
	req.Header.Set("Hx-Target", "children")
	w := httptest.NewRecorder()
	newVersionedHandlers(t).BrowsePage(w, req)
	body := w.Body.String()
	if w.Code != http.StatusOK || !strings.Contains(body, `id="children-title"`) || strings.Contains(body, `id="level-title"`) || strings.Contains(body, `id="space-title"`) {
		t.Errorf("status %d: %s", w.Code, body)
	}
}

// TestBrowse_UnknownPrefix lists what the typed name may continue as, or
// the run that has it.
func TestBrowse_UnknownPrefix(t *testing.T) {
	h := newVersionedHandlers(t)
	for _, tc := range []struct{ prefix, title, want string }{
		{"data/ra", "No prefix data/ra in this run", "1 prefix under data/ starts with ra: data/raw/"},
		{"d", "No prefix d in this run", "1 prefix starts with d: data/"},
		{"zebra/", "No prefix zebra/ in this run", "No name starts like it either."},
		{"tmp/", "No prefix tmp/ in this run", "The 1 Oct run has it: open it there."},
	} {
		doc := getBrowse(t, h, "inventory=src%2Finv&prefix="+strings.ReplaceAll(tc.prefix, "/", "%2F"))
		if got := squash(doc.Find("#level-title").Text()); got != tc.title {
			t.Errorf("%s: title %q, want %q", tc.prefix, got, tc.title)
		}
		if got := squash(doc.Find("#browse-target").Text()); !strings.Contains(got, tc.want) {
			t.Errorf("%s: %q lacks %q", tc.prefix, got, tc.want)
		}
	}
	link := getBrowse(t, h, "inventory=src%2Finv&prefix=tmp%2F").Find("#browse-target .foot a")
	if got := link.AttrOr("href", ""); got != "/browse?inventory=src%2Finv&prefix=tmp%2F&run=2026-10-01T00-00Z" {
		t.Errorf("the other run opens %q", got)
	}
}

// TestBrowse_Coverage: the line under the totals says when the run was
// scanned, how much of it is old versions and what isn't counted.
func TestBrowse_Coverage(t *testing.T) {
	src := scanOf(1)
	noLatest, current, noClass := src, src, src
	noLatest.IsLatest = false
	current.AllVersions = false
	noClass.StorageClass = false
	old := []costObj{{"a/x", 3 * gib, tiers.Standard}, {"a/x", gib, tiers.Noncurrent(tiers.Standard)}}
	plain := []costObj{{"a/x", 3 * gib, tiers.ITFrequent}}
	for _, tc := range []struct {
		name    string
		objs    []costObj
		source  []format.Source
		classes bool
		want    []string
	}{
		{"old versions", old, []format.Source{src}, true, []string{"Scanned 1 Oct 2026 00:00 UTC.", "old ones are 25.0% of the size, 1.00 GiB and $0.03/mo.", "Not included: incomplete uploads, requests, transfer.", "Prices: us-east-1 list prices"}},
		{"none old", plain, []format.Source{src}, true, []string{"none here is an old one.", "Intelligent-Tiering is all priced as Frequent"}},
		{"no IsLatest", plain, []format.Source{noLatest}, true, []string{"How much of it is old versions is unknown"}},
		{"current only", plain, []format.Source{current}, true, []string{"Counts current versions only"}},
		{"no classes", []costObj{{"a/x", 3 * gib, tiers.Standard}}, []format.Source{noClass}, false, []string{"No storage classes or cost: the inventory has no StorageClass column."}},
		{"nothing recorded", plain, nil, true, []string{"Not included:"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := inventory.NewCatalog(nil)
			t.Cleanup(func() { _ = mgr.Close() })
			dir := buildTestIndex(t, tc.objs, tc.classes, tc.source...)
			if err := mgr.Hydrate(t.Context(), inventory.Info{ID: spaceOlder, Name: "inv", State: inventory.StateLoaded}, dir); err != nil {
				t.Fatal(err)
			}
			doc := getBrowse(t, newWiredHandlers(t, mgr), "")
			got := squash(doc.Find("[data-coverage]").Text())
			for _, want := range tc.want {
				if !strings.Contains(got, want) {
					t.Errorf("%q lacks %q", got, want)
				}
			}
			if tc.source == nil && (strings.Contains(got, "Scanned") || strings.Contains(got, "version")) {
				t.Errorf("%q claims what isn't known", got)
			}
		})
	}
}

// TestBrowse_ClassesWithOldVersions: the class table compares each class
// with the run before and counts old versions as a part of the others.
func TestBrowse_ClassesWithOldVersions(t *testing.T) {
	doc := getBrowse(t, newVersionedHandlers(t), "")
	wantRows(t, "classes", table(doc, ".hero details"),
		"Standard|80.00 GiB|94.1%|+5.00 GiB|$1.84|+$0.12|3",
		"Glacier Flexible Retrieval|5.00 GiB|5.9%|+5.00 GiB|$0.02|+$0.02|1",
		"Old versions, counted above|10.00 GiB|11.8%|−20.00 GiB|$0.23|−$0.47|1")
	if got := squash(doc.Find(".hero summary").Text()); got != "By storage class: Standard 94% of size, >99% of cost; Glacier Flexible Retrieval 6% of size, <1% of cost" {
		t.Errorf("summary %q", got)
	}
}

// options are a picker's choices, the chosen one marked.
func options(doc *goquery.Document, name string) string {
	return strings.Join(doc.Find("select[name="+name+"] option").Map(func(_ int, o *goquery.Selection) string {
		mark := ""
		if _, ok := o.Attr("selected"); ok {
			mark = "*"
		}

		return mark + o.AttrOr("value", "") + "=" + squash(o.Text())
	}), ", ")
}

// TestBrowse_Pickers: without a choice Browse opens the costliest
// inventory's newest loaded run beside the one before; the defaults have
// no value, so a bookmark follows new runs.
func TestBrowse_Pickers(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	for run, size := range map[string]uint64{"2026-01-01T00-00Z": 1, "2026-01-02T00-00Z": 2, "2026-01-03T00-00Z": 3} {
		registerCostIndex(t, mgr, inventory.ID("a/inv/"+run), []costObj{{"x/x", size * gib, tiers.Standard}})
	}
	registerCostIndex(t, mgr, "b/inv/2026-01-01T00-00Z", []costObj{{"x/x", 9 * gib, tiers.Standard}})
	registerCostIndex(t, mgr, "mine", []costObj{{"x/x", 1, tiers.Standard}})
	h := newWiredHandlers(t, mgr)

	doc := getBrowse(t, h, "")
	if got := options(doc, "inventory"); got != "a/inv=a / inv, *b/inv=b / inv, mine=n" {
		t.Errorf("inventories %s", got)
	}
	doc = getBrowse(t, h, "inventory=a%2Finv")
	if got := options(doc, "run"); got != "*=Run: 3 Jan 2026 (latest), 2026-01-02T00-00Z=Run: 2 Jan 2026, 2026-01-01T00-00Z=Run: 1 Jan 2026" {
		t.Errorf("runs %s", got)
	}
	if got := options(doc, "since"); got != "*=Compared with: 2 Jan 2026, 2026-01-01T00-00Z=Compared with: 1 Jan 2026, none=Compared with: nothing" {
		t.Errorf("since %s", got)
	}
	doc = getBrowse(t, h, "inventory=a%2Finv&run=2026-01-02T00-00Z&since=none")
	if got := options(doc, "run"); !strings.Contains(got, "*2026-01-02T00-00Z=") {
		t.Errorf("runs %s", got)
	}
	if got := options(doc, "since"); got != "=Compared with: 1 Jan 2026, *none=Compared with: nothing" {
		t.Errorf("since %s", got)
	}
	if doc := getBrowse(t, h, "inventory=mine"); doc.Find("select[name=run], select[name=since], #browse-form a").Length() != 0 || doc.Find("#level-title").Length() != 1 {
		t.Error("an index registered by hand has no runs to pick")
	}
}

// TestBrowse_NotLoaded: a link to a run that isn't loaded says so and
// where to load it, and never opens another in its place.
func TestBrowse_NotLoaded(t *testing.T) {
	h := newOverviewHandlers(t)
	for query, want := range map[string]string{
		"inventory=src%2Finv&run=2026-10-22T03-00Z": "The run 2026-10-22 03:00 UTC isn't loaded. See its runs",
		"inventory=src%2Fother":                     "No run of src/other is loaded. See its runs",
		"inventory=mine":                            "No run of mine is loaded. See the Overview",
	} {
		doc := getBrowse(t, h, query)
		if got := squash(doc.Find(".note.warn").Text()); got != want {
			t.Errorf("%s: %q, want %q", query, got, want)
		}
		if doc.Find("#level-title, #children").Length() != 0 {
			t.Errorf("%s: opens something else", query)
		}
	}
	if got := options(getBrowse(t, h, "inventory=src%2Finv&run=2026-10-22T03-00Z"), "run"); !strings.HasPrefix(got, "*=Run: pick a loaded run, 2026-10-26T03-00Z=") {
		t.Errorf("runs %s", got)
	}
	if got := squash(getBrowse(t, newWiredHandlers(t, nil), "").Find("main").Text()); !strings.Contains(got, "No run is loaded. Load one on the Overview.") {
		t.Errorf("nothing loaded: %q", got)
	}
}

// TestBrowse_InventoryNotLoadedIsNotPicked: the picker doesn't show
// another inventory as the chosen one.
func TestBrowse_InventoryNotLoadedIsNotPicked(t *testing.T) {
	got := options(getBrowse(t, newOverviewHandlers(t), "inventory=src%2Fother"), "inventory")
	if !strings.HasPrefix(got, "*=pick a loaded inventory, ") || strings.Count(got, "*") != 1 {
		t.Errorf("inventories %s", got)
	}
}

// TestBrowse_PartialsStayOnTheRunShown: links leave out a default run, so
// a partial is asked for with the runs its page shows; one that is gone is
// said to be, not replaced.
func TestBrowse_PartialsStayOnTheRunShown(t *testing.T) {
	h := newVersionedHandlers(t)
	doc := getBrowse(t, h, "")
	if got := doc.Find("#browse-target").AttrOr("hx-headers", ""); got != `{"X-Browse-Run":"2026-10-02T00-00Z","X-Browse-Since":"2026-10-01T00-00Z"}` {
		t.Errorf("page's headers %s", got)
	}
	for name, tc := range map[string]struct {
		run, since string
		status     int
		want       string
	}{
		"the run shown":         {"2026-10-01T00-00Z", "none", http.StatusOK, "tmp/"},
		"a run since unloaded":  {"2026-09-30T00-00Z", "none", http.StatusConflict, "2026-09-30 00:00 UTC isn't loaded"},
		"nothing to compare":    {"2026-10-02T00-00Z", "none", http.StatusOK, "data/"},
		"the other run is gone": {"2026-10-02T00-00Z", "2026-09-30T00-00Z", http.StatusConflict, "run compared with isn't loaded any more"},
	} {
		req := newHXRequest(t, http.MethodGet, "/browse?inventory=src%2Finv&sort=segment")
		req.Header.Set("HX-Target", "children")
		req.Header.Set("X-Browse-Run", tc.run)
		req.Header.Set("X-Browse-Since", tc.since)
		w := httptest.NewRecorder()
		h.BrowsePage(w, req)
		body := w.Body.String()
		if w.Code != tc.status || !strings.Contains(body, tc.want) {
			t.Errorf("%s: %d %s", name, w.Code, body)
		}
		if tc.status == http.StatusOK && (strings.Contains(body, "Change") || strings.Contains(body, "run=")) {
			t.Errorf("%s: compares, or names the run in its links: %s", name, body)
		}
	}
}

func TestAboutPage(t *testing.T) {
	w := httptest.NewRecorder()
	newWiredHandlers(t, nil).AboutPage(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/about", http.NoBody))
	text := squash(parseHTML(t, w.Body.String()).Find("main").Text())
	for _, want := range []string{"About these numbers", "us-east-1 list prices", "incomplete multipart uploads", "Old version"} {
		if !strings.Contains(text, want) {
			t.Errorf("page lacks %q", want)
		}
	}
}

// TestBrowseLevelAPI_UnknownPrefix: a missing prefix comes with those it
// may be the start of.
func TestBrowseLevelAPI_UnknownPrefix(t *testing.T) {
	got := getJSON[client.BrowseResponse](t, newVersionedHandlers(t).BrowseLevelAPI, "/api/browse?inventory_id=src%2Finv%2F2026-10-02T00-00Z&prefix=data%2Fraw%2F20")
	if !got.NotFound || !slices.Equal(got.Matches, []string{"data/raw/2025/", "data/raw/2026/"}) {
		t.Errorf("not found %v, matches %q", got.NotFound, got.Matches)
	}
}
