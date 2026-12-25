package handlers_test

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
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

const (
	levelID   = "logs/inv/2026-01-01T00-00Z"
	levelNext = "logs/inv/2026-01-02T00-00Z"
)

// levelPages opens a prefix through Browse and through Compare.
var levelPages = map[string]func(t *testing.T, h *handlers.Handlers, q url.Values, hx bool) *httptest.ResponseRecorder{
	"browse": func(t *testing.T, h *handlers.Handlers, q url.Values, hx bool) *httptest.ResponseRecorder {
		t.Helper()
		q.Set("inventory", "logs/inv")
		q.Set("run", "2026-01-01T00-00Z")

		return serveLevel(t, h.BrowsePage, "/browse?"+q.Encode(), hx)
	},
	"compare": func(t *testing.T, h *handlers.Handlers, q url.Values, hx bool) *httptest.ResponseRecorder {
		t.Helper()
		q.Set("from", levelID)
		q.Set("to", levelNext)

		return serveLevel(t, h.ComparePage, "/compare?"+q.Encode(), hx)
	},
}

func serveLevel(t *testing.T, serve http.HandlerFunc, target string, hx bool) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody)
	if hx {
		req.Header.Set("HX-Request", "true")
	}
	w := httptest.NewRecorder()
	serve(w, req)

	return w
}

func levelHandlers(t *testing.T, objs []costObj) *handlers.Handlers {
	t.Helper()
	mgr := loadCostIndex(t, levelID, objs)
	registerCostIndex(t, mgr, levelNext, append([]costObj{{"zz/x", 1, tiers.Standard}}, objs...))

	return newWiredHandlers(t, mgr)
}

// TestLevelPages_TypedPrefix: a prefix typed without its slash, or as an
// s3:// URL of the run's bucket, opens the prefix it means, and the box
// then shows that prefix.
func TestLevelPages_TypedPrefix(t *testing.T) {
	h := levelHandlers(t, []costObj{{"data/2024/x", 1, tiers.Standard}})
	for page, open := range levelPages {
		for typed, want := range map[string]string{
			"data/2024":             "data/2024/",
			"data/2024/":            "data/2024/",
			"s3://logs/data/2024":   "data/2024/",
			"s3://logs/data/":       "data/",
			"s3://logs":             "",
			"nope":                  "nope",
			"s3://other/data/2024/": "s3://other/data/2024/",
		} {
			doc := parseHTMLFragment(t, open(t, h, url.Values{"prefix": {typed}}, false).Body.String())
			if got := doc.Find("#prefix").AttrOr("value", ""); got != want {
				t.Errorf("%s %q: box = %q, want %q", page, typed, got, want)
			}
			title := squash(doc.Find("#level-title").Text())
			if found := strings.HasPrefix(title, "s3://logs/"); found != (want == "" || strings.HasPrefix(want, "data/")) {
				t.Errorf("%s %q: title %q", page, typed, title)
			}
		}
	}
}

// TestLevelPages_KeysShownExactly: names keep their spaces, characters
// that don't show are written as escapes, an empty name is labelled, and
// submitting the form asks for the prefix that is shown.
func TestLevelPages_KeysShownExactly(t *testing.T) {
	const odd = "tab\there  two\u202egnp"
	h := levelHandlers(t, []costObj{{odd + "/sub/x", 2, tiers.Standard}, {"/x", 1, tiers.Standard}})
	for page, open := range levelPages {
		rows := parseHTMLFragment(t, open(t, h, url.Values{"show_unchanged": {"true"}}, true).Body.String()).Find("table").Last().Find("tbody td.n")
		var names []string
		rows.Each(func(_ int, s *goquery.Selection) {
			names = append(names, s.Text())
			if s.Find("bdi.key").Length() == 0 && !strings.Contains(s.Text(), "(empty name)") {
				t.Errorf("%s: %q isn't isolated and pre-wrapped", page, s.Text())
			}
		})
		all := strings.Join(names, "|")
		for _, want := range []string{`tab\there  two\u202egnp/`, "(empty name)/"} {
			if !strings.Contains(all, want) {
				t.Errorf("%s: names %q lack %q", page, all, want)
			}
		}

		doc := parseHTMLFragment(t, open(t, h, url.Values{"prefix": {odd + "/"}}, false).Body.String())
		form := url.Values{"prefix": {doc.Find("#prefix").AttrOr("value", "")}, "show_unchanged": {"true"}}
		doc.Find(`input[type="hidden"][form]`).Each(func(_ int, i *goquery.Selection) { form.Set(i.AttrOr("name", ""), i.AttrOr("value", "")) })
		if form.Get("escaped") != "true" || strings.ContainsAny(form.Get("prefix"), "\t\u202e") {
			t.Errorf("%s: form sends %v, want the prefix escaped", page, form)
		}
		if body := open(t, h, form, true).Body.String(); !strings.Contains(body, "sub") {
			t.Errorf("%s: submitting %v doesn't open the prefix shown", page, form)
		}
	}
}

// TestLevelPages_DamagedIndexSaysSo: an index whose children can't be
// read is an error on the page, in a partial and in the API, never an
// empty folder.
func TestLevelPages_DamagedIndexSaysSo(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	objs := []costObj{{"a/b/x", 1, tiers.Standard}, {"c/x", 2, tiers.Standard}}
	for _, id := range []inventory.ID{levelID, levelNext} {
		dir := buildCostIndex(t, objs)
		breakChildren(t, dir)
		if err := mgr.Register(t.Context(), id, "n", dir); err != nil {
			t.Fatal(err)
		}
		if err := mgr.Load(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}
	h := newWiredHandlers(t, mgr)
	for page, open := range levelPages {
		for _, hx := range []bool{false, true} {
			w := open(t, h, url.Values{}, hx)
			if w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), "can&#39;t be read") && !strings.Contains(w.Body.String(), "can't be read") {
				t.Errorf("%s (partial %v): status %d, body %.200q; want 500 and the reason", page, hx, w.Code, w.Body.String())
			}
		}
	}
	for target, serve := range map[string]http.HandlerFunc{
		"/api/browse?inventory_id=" + levelID:               h.BrowseLevelAPI,
		"/api/compare?from=" + levelID + "&to=" + levelNext: h.CompareLevelAPI,
	} {
		if w := serveLevel(t, serve, target, false); w.Code != http.StatusInternalServerError {
			t.Errorf("%s: status %d, want 500", target, w.Code)
		}
	}
}

// breakChildren points the root's children outside the index.
func breakChildren(t *testing.T, dir string) {
	t.Helper()
	r, err := format.OpenCoreStats(dir)
	if err != nil {
		t.Fatal(err)
	}
	stride := r.Stride()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	data, err := root.ReadFile(format.CoreStatsFile)
	if err != nil {
		t.Fatal(err)
	}
	off := format.HeaderSize + format.CoreStatsStrideBytes + stride.Count + stride.Bytes
	for i := range stride.ChildStart {
		data[off+i] = 0xff
	}
	if err := root.WriteFile(format.CoreStatsFile, data, format.FilePerm); err != nil {
		t.Fatal(err)
	}
}

// TestLevelPages_UnpricedTiers: storage classes without a price are
// named, never shown as free.
func TestLevelPages_UnpricedTiers(t *testing.T) {
	h := levelHandlers(t, []costObj{{"a/x", gib, tiers.Outposts}, {"b/x", gib, tiers.Standard}})
	doc := parseHTMLFragment(t, levelPages["browse"](t, h, url.Values{}, true).Body.String())
	if got := squash(doc.Find(".hero").Text()); !strings.Contains(got, "Without Outposts: not priced.") {
		t.Errorf("summary %q doesn't name the unpriced class", got)
	}
	rows := map[string]string{}
	doc.Find("tbody tr").Each(func(_ int, tr *goquery.Selection) {
		rows[squash(tr.Find("td").First().Text())] = squash(visibleText(tr.Find(`td[data-u="/mo"]`)))
	})
	for name, want := range map[string]string{"Outposts": "not priced", "a/": "not priced", "Standard": "$0.03", "b/": "$0.03"} {
		if rows[name] != want {
			t.Errorf("%s costs %q, want %q", name, rows[name], want)
		}
	}
}

// TestUnpricedClassesAreNamed: every total that leaves out a class without
// a price names it, also when only the run compared with holds it.
func TestUnpricedClassesAreNamed(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	registerCostIndex(t, mgr, levelID, []costObj{{"a/x", 9 * gib, tiers.Outposts}, {"b/x", gib, tiers.Standard}})
	registerCostIndex(t, mgr, levelNext, []costObj{{"b/x", gib, tiers.Standard}, {"b/y", gib, tiers.Snow}})
	h := newWiredHandlers(t, mgr)

	from, to := url.QueryEscape(levelID), url.QueryEscape(levelNext)
	compared := getJSON[client.CompareResponse](t, h.CompareLevelAPI, "/api/compare?from="+from+"&to="+to)
	space := getJSON[client.SpaceResponse](t, h.SpaceAPI, "/api/space?inventory_id="+from)
	priced := getJSON[client.SpaceResponse](t, h.SpaceAPI, "/api/space?prefix=b%2F&inventory_id="+from)
	browse := getJSON[client.BrowseResponse](t, h.BrowseLevelAPI, "/api/browse?inventory_id="+to+"&compare_with="+from)
	for name, c := range map[string]struct{ got, want []string }{
		"compare":       {compared.UnpricedTiers, []string{"OUTPOSTS", "SNOW"}},
		"space":         {space.UnpricedTiers, []string{"OUTPOSTS"}},
		"priced prefix": {priced.UnpricedTiers, nil},
		"browse before": {browse.Before.UnpricedTiers, []string{"OUTPOSTS"}},
	} {
		if !slices.Equal(c.got, c.want) {
			t.Errorf("%s API: unpriced_tiers = %q, want %q", name, c.got, c.want)
		}
	}

	const note = "Without Outposts, Snow: not priced."
	browsed := serveLevel(t, h.BrowsePage, "/browse?inventory=logs/inv&since="+url.QueryEscape("2026-01-01T00-00Z"), true)
	pages := map[string]*goquery.Document{
		"browse":   parseHTMLFragment(t, browsed.Body.String()),
		"compare":  parseHTMLFragment(t, levelPages["compare"](t, h, url.Values{}, true).Body.String()),
		"overview": getOverview(t, h),
		"runs":     getRuns(t, h, "logs/inv", ""),
	}
	for name, doc := range pages {
		if got := squash(doc.Text()); !strings.Contains(got, note) {
			t.Errorf("%s page doesn't say %q: %s", name, note, got)
		}
	}
}

// noClassHandlers is a server with two loaded runs whose inventory has
// no StorageClass column.
func noClassHandlers(t *testing.T) *handlers.Handlers {
	t.Helper()
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	for _, id := range []inventory.ID{levelID, levelNext} {
		dir := buildTestIndex(t, []costObj{{"a/x", 1, tiers.Standard}, {"b/x", 2, tiers.Standard}}, false)
		if err := mgr.Register(t.Context(), id, "n", dir); err != nil {
			t.Fatal(err)
		}
		if err := mgr.Load(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}

	return newWiredHandlers(t, mgr)
}

// TestLevelPages_WithoutStorageClassHasNoCost: an inventory without a
// StorageClass column has no costs to show or sort by, and says so.
func TestLevelPages_WithoutStorageClassHasNoCost(t *testing.T) {
	h := noClassHandlers(t)
	for page, open := range levelPages {
		w := open(t, h, url.Values{"sort": {"cost"}, "dir": {"asc"}, "show_unchanged": {"true"}}, true)
		if w.Code != http.StatusOK {
			t.Fatalf("%s: status %d", page, w.Code)
		}
		body := w.Body.String()
		if strings.Contains(body, "Est. cost") || strings.Contains(body, "sort=cost") || strings.Contains(body, "$") {
			t.Errorf("%s: shows costs without storage classes", page)
		}
		if !strings.Contains(body, "StorageClass column") {
			t.Errorf("%s: doesn't say why there are no costs", page)
		}
	}
	w := levelPages["browse"](t, h, url.Values{"sort": {"cost"}}, true)
	if got := squash(parseHTMLFragment(t, w.Body.String()).Find(`th[aria-sort="descending"]`).Text()); !strings.HasPrefix(got, "Size") {
		t.Errorf("sort=cost sorts by %q, want size", got)
	}
}

// TestCompare_ClassesKnownOnOneSide: a run whose classes are unknown is
// not compared by cost or class with one whose are.
func TestCompare_ClassesKnownOnOneSide(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	registerCostIndex(t, mgr, levelID, []costObj{{"a/x", 1, tiers.Standard}, {"b/x", 2, tiers.GlacierFR}, {"z", 9 * gib, tiers.Standard}})
	dir := buildTestIndex(t, []costObj{{"a/x", 1, tiers.Standard}, {"b/x", 2, tiers.Standard}, {"z", 9 * gib, tiers.Standard}}, false)
	if err := mgr.Register(t.Context(), levelNext, "n", dir); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Load(t.Context(), levelNext); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	q := url.Values{"from": {string(levelID)}, "to": {string(levelNext)}}
	newWiredHandlers(t, mgr).CompareLevelAPI(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/compare?"+q.Encode(), http.NoBody))
	var resp client.CompareResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.NoStorageClassFrom || !resp.NoStorageClassTo {
		t.Errorf("no storage class = %v, %v; want only the To run", resp.NoStorageClassFrom, resp.NoStorageClassTo)
	}
	if resp.Self.HasCost || resp.StatusCounts.Unchanged != 2 {
		t.Errorf("has cost = %v, counts = %+v; want no cost and both prefixes unchanged", resp.Self.HasCost, resp.StatusCounts)
	}
	if resp.DirectFrom != resp.DirectTo || resp.DirectFrom.MonthlyCostMicrodollars != 0 {
		t.Errorf("direct = %+v, %+v; want the same objects without a cost", resp.DirectFrom, resp.DirectTo)
	}
}

// TestBrowse_ClassesUnknownNow: a run whose classes are unknown doesn't
// show those of the run before as gone.
func TestBrowse_ClassesUnknownNow(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	registerCostIndex(t, mgr, levelID, []costObj{{"a/x", 9 * gib, tiers.Standard}})
	dir := buildTestIndex(t, []costObj{{"a/x", 9 * gib, tiers.Standard}}, false)
	if err := mgr.Hydrate(t.Context(), inventory.Info{ID: levelNext, State: inventory.StateLoaded}, dir); err != nil {
		t.Fatal(err)
	}
	doc := getBrowse(t, newWiredHandlers(t, mgr), "")
	if doc.Find(".hero details").Length() != 0 || !strings.Contains(doc.Find(".hero .t").Text(), "changes since") {
		t.Errorf("totals %s", squash(doc.Find(".hero").Text()))
	}
}

// TestStatsAPI_WithoutStorageClass: neither the stats nor the batch route
// prices objects whose class is unknown.
func TestStatsAPI_WithoutStorageClass(t *testing.T) {
	h := noClassHandlers(t)
	w := httptest.NewRecorder()
	q := url.Values{"inventory_id": {string(levelID)}, "prefix": {""}, "show_tiers": {"true"}, "estimate_cost": {"true"}}
	h.GetStatsAPI(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/stats?"+q.Encode(), http.NoBody))
	var resp client.StatsResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp.NoStorageClass || resp.CostEstimate != nil || resp.TierBreakdown != nil || resp.ObjectCount != 2 {
		t.Errorf("stats = %+v, want 2 objects, no tiers, no cost and the reason", resp)
	}
}

// TestCompareAPI_UnpricedSideHasNoCost: a side whose classes have no price
// leaves the change in cost unknown, as on the page.
func TestCompareAPI_UnpricedSideHasNoCost(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	registerCostIndex(t, mgr, levelID, []costObj{{"a/x", 9 * gib, tiers.Outposts}, {"b/x", gib, tiers.Standard}})
	registerCostIndex(t, mgr, levelNext, []costObj{{"a/x", 9 * gib, tiers.Standard}, {"c/x", gib, tiers.Standard}})
	w := httptest.NewRecorder()
	q := url.Values{"from": {string(levelID)}, "to": {string(levelNext)}, "sort": {"segment"}}
	newWiredHandlers(t, mgr).CompareLevelAPI(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/compare?"+q.Encode(), http.NoBody))
	var resp client.CompareResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for i := range resp.Children {
		got[resp.Children[i].Segment] = resp.Children[i].HasCost
	}
	if want := map[string]bool{"a": false, "b": true, "c": true}; !maps.Equal(got, want) {
		t.Errorf("has_cost = %v, want %v", got, want)
	}
}
