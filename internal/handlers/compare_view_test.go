package handlers_test

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/PuerkitoBio/goquery"
	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

const (
	viewFromID inventory.ID = "my-bucket/inv/2026-01-01T00-00Z"
	viewToID   inventory.ID = "my-bucket/inv/2026-01-02T00-00Z"
)

// compareViewHandlers loads two runs of one configuration whose root
// children grew ("grew"), shrank ("shrank"), stayed ("same"), appeared
// ("new") and went away ("gone"). The root as a whole grew.
func compareViewHandlers(t *testing.T) *handlers.Handlers {
	t.Helper()
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	registerCostIndex(t, mgr, viewFromID, []costObj{
		{"grew/x", 1 * gib, tiers.Standard},
		{"shrank/x", 2 * gib, tiers.Standard},
		{"same/x", 1, tiers.Standard},
		{"gone/x", 5, tiers.Standard},
	})
	registerCostIndex(t, mgr, viewToID, []costObj{
		{"grew/x", 4 * gib, tiers.Standard},
		{"shrank/x", 1 * gib, tiers.Standard},
		{"same/x", 1, tiers.Standard},
		{"new/x", 7, tiers.Standard},
	})

	return newWiredHandlers(t, mgr)
}

func compareViewGet(t *testing.T, h *handlers.Handlers, target string) *goquery.Document {
	t.Helper()
	w := httptest.NewRecorder()
	h.ComparePage(w, newHXRequest(t, http.MethodGet, target))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}

	return parseHTMLFragment(t, w.Body.String())
}

func compareViewTarget() string {
	return "/compare?" + url.Values{"from": {string(viewFromID)}, "to": {string(viewToID)}, "show_unchanged": {"true"}}.Encode()
}

// compareRows maps each child row's segment to the row.
func compareRows(doc *goquery.Document) map[string]*goquery.Selection {
	rows := map[string]*goquery.Selection{}
	doc.Find("tbody tr").Each(func(_ int, tr *goquery.Selection) {
		seg := strings.TrimSuffix(strings.TrimSpace(tr.Find("td.n").Text()), "/")
		rows[seg] = tr
	})

	return rows
}

func TestComparePartial_GrowthAndShrinkageAreMarked(t *testing.T) {
	doc := compareViewGet(t, compareViewHandlers(t), compareViewTarget())
	rows := compareRows(doc)
	for seg, class := range map[string]string{"grew": "up", "shrank": "down", "same": "m", "new": "up", "gone": "down"} {
		tr, ok := rows[seg]
		if !ok {
			t.Fatalf("no row for %q", seg)
		}
		size := tr.Find("td").Eq(2).Find("span").First()
		if !size.HasClass(class) {
			t.Errorf("%s size delta %q: class %q, want %s", seg, squash(size.Text()), size.AttrOr("class", ""), class)
		}
	}
	if !rows["grew"].Find("td").Eq(2).Find("span").First().HasClass("big") {
		t.Error("the largest size change doesn't stand out")
	}
	if hero := doc.Find(".hero .t"); hero.Find(".up").Length() != 2 || !strings.HasPrefix(squash(visibleText(hero)), "+$0.05 (+67%)") {
		t.Errorf("totals %q, want the root's cost and size up", squash(visibleText(hero)))
	}
}

func TestComparePartial_TagsOnlyNewAndRemovedRows(t *testing.T) {
	rows := compareRows(compareViewGet(t, compareViewHandlers(t), compareViewTarget()))
	for seg, badge := range map[string]string{"grew": "", "shrank": "", "same": "", "new": "added", "gone": "removed"} {
		tr, ok := rows[seg]
		if !ok {
			t.Fatalf("no row for %q", seg)
		}
		got := strings.TrimSpace(tr.Find("td").Eq(1).Find(".tag").Text())
		if got != badge {
			t.Errorf("%s badge = %q, want %q", seg, got, badge)
		}
	}
}

func TestCompare_PutCostOnlyInJSON(t *testing.T) {
	h := compareViewHandlers(t)
	doc := compareViewGet(t, h, compareViewTarget())
	if html, _ := doc.Html(); strings.Contains(html, "PUT") {
		t.Error("compare HTML still shows the PUT API cost")
	}

	w := httptest.NewRecorder()
	h.CompareLevelAPI(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, compareViewTarget(), http.NoBody))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	self, _ := resp["self"].(map[string]any)
	for _, k := range []string{"api_cost_before_microdollars", "api_cost_after_microdollars", "api_cost_delta_microdollars"} {
		if _, ok := self[k]; !ok {
			t.Errorf("JSON self lacks %s", k)
		}
	}
}

func TestComparePartial_RootTitledWithBucket(t *testing.T) {
	doc := compareViewGet(t, compareViewHandlers(t), compareViewTarget())
	if got := strings.TrimSpace(doc.Find("#level-title").Text()); got != "s3://my-bucket/" {
		t.Errorf("title = %q, want s3://my-bucket/", got)
	}
	if html, _ := doc.Html(); strings.Contains(html, "Root") || strings.Contains(html, "the root") {
		t.Error(`root still says "Root" or "the root"`)
	}
}

// TestComparePartial_DirectObjectsRow: the objects directly at a level
// have their own row, compared like the others and hidden with the
// unchanged ones.
func TestComparePartial_DirectObjectsRow(t *testing.T) {
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	registerCostIndex(t, mgr, viewFromID, []costObj{{"a/x", 1, tiers.Standard}, {"a/b/x", 10, tiers.Standard}, {"top", 3, tiers.Standard}})
	registerCostIndex(t, mgr, viewToID, []costObj{{"a/x", 1, tiers.Standard}, {"a/b/x", 10, tiers.Standard}, {"top", 3, tiers.Standard}, {"top2", 4, tiers.Standard}})
	h := newWiredHandlers(t, mgr)

	rows := compareViewGet(t, h, compareViewTarget()).Find("tbody tr")
	if _, ok := rows.First().Attr("data-direct"); rows.Length() != 2 || !ok {
		t.Fatalf("rows = %d (first is direct: %v), want the direct objects, then a/", rows.Length(), ok)
	}
	if got := strings.Join(strings.Fields(visibleText(rows.First().Find("td").Eq(2))), " "); got != "+4 B (+133%) 3 B → 7 B" {
		t.Errorf("direct size = %q", got)
	}

	hidden := "/compare?" + url.Values{"from": {string(viewFromID)}, "to": {string(viewToID)}, "prefix": {"a/"}}.Encode()
	if n := compareViewGet(t, h, hidden).Find("tbody tr").Length(); n != 0 {
		t.Errorf("rows under a/ = %d with unchanged hidden, want none", n)
	}
	shown := compareViewGet(t, h, hidden+"&show_unchanged=true").Find("tbody tr")
	if got := strings.Join(strings.Fields(visibleText(shown.First().Find("td").Eq(2))), " "); !strings.HasPrefix(got, "0 1 B") {
		t.Errorf("direct size change under a/ = %q, want none", got)
	}

	w := httptest.NewRecorder()
	h.CompareLevelAPI(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, compareViewTarget(), http.NoBody))
	var resp client.CompareResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.DirectFrom.TotalBytes != 3 || resp.DirectTo.TotalBytes != 7 || resp.DirectTo.ObjectCount != 2 {
		t.Errorf("JSON direct = %+v → %+v", resp.DirectFrom, resp.DirectTo)
	}
}

// TestComparePartial_SwapKeepsTheView: Swap turns the runs round and
// keeps the prefix, order, filter and page size.
func TestComparePartial_SwapKeepsTheView(t *testing.T) {
	q := url.Values{"from": {string(viewFromID)}, "to": {string(viewToID)}, "prefix": {"grew/"}, "sort": {"objects"}, "dir": {"asc"}, "page_size": {"25"}, "show_unchanged": {"true"}, "page": {"1"}}
	doc := compareViewGet(t, compareViewHandlers(t), "/compare?"+q.Encode())
	var href string
	doc.Find("a").Each(func(_ int, a *goquery.Selection) {
		if strings.Contains(a.Text(), "Swap direction") {
			href, _ = a.Attr("href")
		}
	})
	q.Set("from", string(viewToID))
	q.Set("to", string(viewFromID))
	q.Del("page")
	if want := "/compare?" + q.Encode(); href != want {
		t.Errorf("Swap\n got %q\nwant %q", href, want)
	}
	fields := map[string]string{}
	doc.Find(`input[type="hidden"][form="compare-form"]`).Each(func(_ int, i *goquery.Selection) {
		fields[i.AttrOr("name", "")] = i.AttrOr("value", "")
	})
	want := map[string]string{"sort": "objects", "dir": "asc", "page_size": "25", "show_unchanged": "true"}
	if !maps.Equal(fields, want) {
		t.Errorf("form keeps %v, want %v", fields, want)
	}
	if got := doc.Find("[data-level-form]").AttrOr("data-prefix", ""); got != "grew/" {
		t.Errorf("prefix box = %q, want grew/", got)
	}
}
