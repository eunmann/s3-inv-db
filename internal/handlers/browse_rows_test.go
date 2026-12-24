package handlers_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/PuerkitoBio/goquery"
	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// TestBrowseLevelAPI_RowsMatchIndex: every row's prefix, numbers and
// cost equal what the index gives for that child directly (its full
// prefix and a full cost computation), for names with empty, punctuated
// and multi-byte segments, at the root and one level down.
func TestBrowseLevelAPI_RowsMatchIndex(t *testing.T) {
	const id = "src/inv/2026-01-01T00-00Z"
	mgr := loadCostIndex(t, id, []costObj{
		{"a//x", 3 * gib, tiers.Standard},
		{"a/b/x", 1 * gib, tiers.GlacierFR},
		{"a-b/x", 2 * gib, tiers.StandardIA},
		{"a/b-c/y", 5, tiers.Standard},
		{"émoji/ü/z", 7 * gib, tiers.Standard},
		{"top", 1, tiers.Standard},
	})
	h := newWiredHandlers(t, mgr)
	prices := pricing.DefaultUSEast1Prices()
	for _, prefix := range []string{"", "a/", "émoji/"} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/browse?inventory_id="+id+"&prefix="+url.QueryEscape(prefix), http.NoBody)
		w := httptest.NewRecorder()
		h.BrowseLevelAPI(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("%q: status %d: %s", prefix, w.Code, w.Body.String())
		}
		var resp client.BrowseResponse
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		if len(resp.Children) == 0 {
			t.Fatalf("%q: no children", prefix)
		}
		err := mgr.WithIndex(id, func(idx *indexread.Index) error {
			for _, c := range resp.Children {
				pos, ok := idx.Lookup(c.Prefix)
				if !ok {
					t.Fatalf("%q: row prefix %q is not in the index", prefix, c.Prefix)
				}
				full, err := idx.PrefixString(pos)
				if err != nil || full != c.Prefix {
					t.Errorf("row %q: index prefix %q (%v)", c.Prefix, full, err)
				}
				st := idx.Stats(pos)
				want := pricing.ComputeMonthlyCost(idx.TierBreakdown(pos), prices).TotalMicrodollars
				if c.ObjectCount != st.ObjectCount || c.TotalBytes != st.TotalBytes || c.MonthlyCostMicrodollars != want || c.HasChildren != idx.HasChildren(pos) {
					t.Errorf("row %q: got %+v, want stats %+v cost %d children %v", c.Prefix, c, st, want, idx.HasChildren(pos))
				}
			}

			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// TestBrowseLevelAPI_DefaultSortIsSizeDescending: with no sort param a
// level lists its largest children first.
func TestBrowseLevelAPI_DefaultSortIsSizeDescending(t *testing.T) {
	const id = "src/inv/2026-01-01T00-00Z"
	mgr := loadCostIndex(t, id, []costObj{
		{"a/x", 1, tiers.Standard},
		{"b/x", 3 * gib, tiers.Standard},
		{"c/x", 2 * gib, tiers.Standard},
	})
	h := newWiredHandlers(t, mgr)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/browse?inventory_id="+id, http.NoBody)
	w := httptest.NewRecorder()
	h.BrowseLevelAPI(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var resp client.BrowseResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Sort != "size" || resp.Dir != "desc" {
		t.Errorf("sort = %q %q, want size desc", resp.Sort, resp.Dir)
	}
	got := make([]string, 0, len(resp.Children))
	for _, c := range resp.Children {
		got = append(got, c.Segment)
	}
	if want := "b,c,a"; strings.Join(got, ",") != want {
		t.Errorf("children = %v, want %s", got, want)
	}
}

// TestBrowsePartial_RowsShowFormattedNumbers: the HTML rows render each
// child's formatted count, size and cost, which only the HTML path
// builds.
func TestBrowsePartial_RowsShowFormattedNumbers(t *testing.T) {
	const id = "src/inv/2026-01-01T00-00Z"
	mgr := loadCostIndex(t, id, []costObj{
		{"a/x", 3 * gib, tiers.Standard},
		{"b/x", 1 * gib, tiers.GlacierFR},
		{"b/y", 5, tiers.Standard},
		{"c/d/x", 7 * gib, tiers.StandardIA},
	})
	h := newWiredHandlers(t, mgr)
	w := httptest.NewRecorder()
	h.BrowsePage(w, newHXRequest(t, http.MethodGet, "/browse?inventory_id="+url.QueryEscape(id)))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	rows := parseHTMLFragment(t, w.Body.String()).Find("table").Last().Find("tbody tr") // the children table follows the tier table
	if rows.Length() != 3 {
		t.Fatalf("rows = %d, want 3", rows.Length())
	}
	prices := pricing.DefaultUSEast1Prices()
	err := mgr.WithIndex(id, func(idx *indexread.Index) error {
		root, _ := idx.Lookup("")
		rootBytes := idx.Stats(root).TotalBytes
		rows.Each(func(_ int, tr *goquery.Selection) {
			cells := tr.Find("td")
			seg := strings.TrimSuffix(strings.TrimSpace(cells.Eq(0).Text()), "/")
			pos, ok := idx.Lookup(seg + "/")
			if !ok {
				t.Fatalf("row %q not in index", seg)
			}
			st := idx.Stats(pos)
			// Name, Size, % of level, Objects, Est. cost / month.
			want := []string{
				humanfmt.BytesUint64(st.TotalBytes),
				fmt.Sprintf("%.1f%%", float64(st.TotalBytes)/float64(rootBytes)*100),
				humanfmt.CountUint64(st.ObjectCount),
				pricing.FormatCost(pricing.ComputeMonthlyCost(idx.TierBreakdown(pos), prices).TotalMicrodollars),
			}
			for i, w := range want {
				if got := strings.TrimSpace(visibleText(cells.Eq(i + 1))); got != w {
					t.Errorf("row %q cell %d = %q, want %q", seg, i+1, got, w)
				}
			}
		})

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestBrowse_DirectObjectsCompleteTheLevel: the objects directly at a
// prefix are shown first on every page, and with every child they add
// up to the level.
func TestBrowse_DirectObjectsCompleteTheLevel(t *testing.T) {
	const id = "src/inv/2026-01-01T00-00Z"
	h := newWiredHandlers(t, loadCostIndex(t, id, []costObj{
		{"p/a/x", 6 * gib, tiers.Standard},
		{"p/b/x", 3 * gib, tiers.GlacierFR},
		{"p/x", 1 * gib, tiers.StandardIA},
	}))
	get := func(q url.Values) client.BrowseResponse {
		t.Helper()
		w := httptest.NewRecorder()
		h.BrowseLevelAPI(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/browse?"+q.Encode(), http.NoBody))
		var resp client.BrowseResponse
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}

		return resp
	}
	level := get(url.Values{"inventory_id": {id}, "prefix": {"p/"}, "direct": {"true"}})
	if level.Direct == nil {
		t.Fatal("no direct objects")
	}
	sum := *level.Direct
	for _, c := range level.Children {
		sum.ObjectCount += c.ObjectCount
		sum.TotalBytes += c.TotalBytes
		sum.MonthlyCostMicrodollars += c.MonthlyCostMicrodollars
	}
	want := client.DirectObjects{ObjectCount: level.Stats.ObjectCount, TotalBytes: level.Stats.TotalBytes, MonthlyCostMicrodollars: level.Stats.CostEstimate.TotalMicrodollars}
	if level.Direct.ObjectCount != 1 || sum != want {
		t.Errorf("direct %+v and the children add up to %+v, want %+v", *level.Direct, sum, want)
	}

	for _, page := range []string{"1", "2"} {
		w := httptest.NewRecorder()
		h.BrowsePage(w, newHXRequest(t, http.MethodGet, "/browse?"+url.Values{"inventory_id": {id}, "prefix": {"p/"}, "page_size": {"1"}, "page": {page}}.Encode()))
		rows := parseHTMLFragment(t, w.Body.String()).Find("table").Last().Find("tbody tr")
		if _, ok := rows.First().Attr("data-direct"); rows.Length() != 2 || !ok {
			t.Fatalf("page %s: %d rows (first is direct: %v), want the direct objects and one child", page, rows.Length(), ok)
		}
		if got := strings.TrimSpace(visibleText(rows.First().Find("td").Eq(2))); got != "10.0%" {
			t.Errorf("page %s: direct share = %q, want 10.0%%", page, got)
		}
	}
}

// TestBrowse_LargeLevelLoadsDirectObjectsApart: a level's page doesn't
// read every child for the row of its direct objects; the row comes from
// its own request.
func TestBrowse_LargeLevelLoadsDirectObjectsApart(t *testing.T) {
	const id = "src/inv/2026-01-01T00-00Z"
	objs := make([]costObj, 0, inventory.LevelCacheMinChildren+1)
	objs = append(objs, costObj{"p/x", 1 * gib, tiers.StandardIA})
	for i := range inventory.LevelCacheMinChildren {
		objs = append(objs, costObj{fmt.Sprintf("p/c%04d/x", i), 1, tiers.Standard})
	}
	h := newWiredHandlers(t, loadCostIndex(t, id, objs))
	w := httptest.NewRecorder()
	h.BrowsePage(w, newHXRequest(t, http.MethodGet, "/browse?"+url.Values{"inventory_id": {id}, "prefix": {"p/"}}.Encode()))
	loader := parseHTMLFragment(t, w.Body.String()).Find("tr[data-direct]")
	href, _ := loader.Attr("hx-get")
	if loader.Length() != 1 || !strings.HasPrefix(href, "/partials/browse/direct?") {
		t.Fatalf("%d loaders asking %q", loader.Length(), href)
	}
	direct := func(target string) *goquery.Selection {
		t.Helper()
		w := httptest.NewRecorder()
		h.BrowseDirectPartial(w, newHXRequest(t, http.MethodGet, target))
		if w.Code != http.StatusOK {
			t.Fatalf("%s: status %d: %s", target, w.Code, w.Body)
		}

		return parseHTMLFragment(t, "<table>"+w.Body.String()+"</table>").Find("tr")
	}
	if row := direct(href); row.Length() != 1 || !strings.Contains(row.Text(), "Objects directly at this level") || !strings.Contains(row.Text(), "1.0") {
		t.Errorf("row = %q", squash(row.Text()))
	}
	if rows := direct(strings.Replace(href, "p%2F", "", 1)); rows.Length() != 0 {
		t.Errorf("%d rows for a level without direct objects", rows.Length())
	}
}
