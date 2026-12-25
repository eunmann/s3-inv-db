package handlers_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/PuerkitoBio/goquery"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

func TestShareOf(t *testing.T) {
	tests := []struct {
		name         string
		part, whole  uint64
		label, width string
	}{
		{"zero-byte parent", 0, 0, "—", "0"},
		{"zero-byte child", 0, 100, "0%", "0"},
		{"whole", 100, 100, "100%", "100"},
		{"part", 421, 1000, "42.1%", "42.1"},
		{"rounds half up", 1, 3, "33.3%", "33.3"},
		{"tiny but nonzero", 1, 1_000_000, "<0.1%", "0.0"},
		{"just under whole", 999_999, 1_000_000, ">99.9%", "100.0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			label, width := handlers.ShareOfForTest(tt.part, tt.whole)
			if label != tt.label || width != tt.width {
				t.Errorf("shareOf(%d, %d) = %q, %q; want %q, %q", tt.part, tt.whole, label, width, tt.label, tt.width)
			}
		})
	}
}

// TestBrowsePartial_ZeroByteParentShowsNoShare: a level whose objects
// are all empty has no share to show, not a division by zero.
func TestBrowsePartial_ZeroByteParentShowsNoShare(t *testing.T) {
	const id = "bucket/inv/2026-01-01T00-00Z"
	mgr := loadCostIndex(t, id, []costObj{
		{"a/x", 0, tiers.Standard},
		{"b/x", 0, tiers.Standard},
	})
	h := newWiredHandlers(t, mgr)
	w := httptest.NewRecorder()
	h.BrowsePage(w, newHXRequest(t, http.MethodGet, browseURL(id, "")))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	rows := parseHTMLFragment(t, w.Body.String()).Find("#children tbody tr")
	if rows.Length() != 2 {
		t.Fatalf("rows = %d, want 2", rows.Length())
	}
	for i := range rows.Length() {
		if got := strings.TrimSpace(visibleText(rows.Eq(i).Find("td").Eq(2))); got != "—" {
			t.Errorf("row %d share = %q, want —", i, got)
		}
	}
}

// TestBrowsePartial_SummaryHeadline: the level leads with its cost,
// size and objects, titled with its address; the storage classes are one
// line, their table closed, the largest first.
func TestBrowsePartial_SummaryHeadline(t *testing.T) {
	const id = "my-bucket/inv/2026-01-01T00-00Z"
	mgr := loadCostIndex(t, id, []costObj{
		{"a/x", 1 * gib, tiers.Standard},
		{"b/x", 3 * gib, tiers.GlacierFR},
	})
	h := newWiredHandlers(t, mgr)
	w := httptest.NewRecorder()
	h.BrowsePage(w, newHXRequest(t, http.MethodGet, browseURL(id, "")))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	doc := parseHTMLFragment(t, w.Body.String())
	if got := strings.TrimSpace(doc.Find("#level-title").Text()); got != "s3://my-bucket/" {
		t.Errorf("title = %q, want s3://my-bucket/", got)
	}
	hero := squash(visibleText(doc.Find(".hero .t")))
	if want := "$0.04 est./mo 4.00 GiB 2 objects avg object 2.00 GiB"; hero != want {
		t.Errorf("headline = %q, want %q", hero, want)
	}
	details := doc.Find(".hero details")
	if _, open := details.Attr("open"); open {
		t.Error("the class table is open")
	}
	if got, want := squash(details.Find("summary").Text()), "By storage class: Glacier Flexible Retrieval 75% of size, 32% of cost; Standard 25% of size, 68% of cost"; got != want {
		t.Errorf("class line = %q, want %q", got, want)
	}
	var shares []string
	details.Find("tbody tr").Each(func(_ int, tr *goquery.Selection) { shares = append(shares, squash(tr.Find("td").Eq(2).Text())) })
	if got := strings.Join(shares, ","); got != "75.0%,25.0%" {
		t.Errorf("class shares = %s, want the largest first", got)
	}
}
