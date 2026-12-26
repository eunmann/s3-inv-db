package handlers_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/google/go-cmp/cmp"
)

const (
	spaceOlder = "src/inv/2026-10-01T00-00Z"
	spaceNewer = "src/inv/2026-10-02T00-00Z"
)

// scanOf says when run day of October was scanned, all versions listed.
func scanOf(day int) format.Source {
	return format.Source{Bucket: "src", ScannedAt: time.Date(2026, 10, day, 0, 0, 0, 0, time.UTC), AllVersions: true, IsLatest: true, StorageClass: true}
}

// newVersionedHandlers serves two runs of a versioned bucket. In the
// newer, raw/2026/ is new, tmp/ is gone and a 5 GiB log moved to Glacier.
func newVersionedHandlers(t *testing.T) *handlers.Handlers {
	t.Helper()
	old := tiers.Noncurrent(tiers.Standard)
	runs := map[inventory.ID]string{
		spaceOlder: buildTestIndex(t, []costObj{
			{"data/raw/2025/a", 40 * gib, tiers.Standard},
			{"data/raw/2025/a", 10 * gib, old},
			{"data/logs/x", 5 * gib, tiers.Standard},
			{"tmp/t", 20 * gib, old},
		}, true, scanOf(1)),
		spaceNewer: buildTestIndex(t, []costObj{
			{"data/raw/2025/a", 40 * gib, tiers.Standard},
			{"data/raw/2025/a", 10 * gib, old},
			{"data/raw/2026/b", 30 * gib, tiers.Standard},
			{"data/logs/x", 5 * gib, tiers.GlacierFR},
		}, true, scanOf(2)),
	}
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	for id, dir := range runs {
		if err := mgr.Hydrate(t.Context(), inventory.Info{ID: id, Name: "inv", State: inventory.StateLoaded}, dir); err != nil {
			t.Fatal(err)
		}
	}

	return newWiredHandlers(t, mgr)
}

// getJSON answers target from handler, decoded.
//
//nolint:ireturn // T is the response's struct
func getJSON[T any](t *testing.T, handler http.HandlerFunc, target string, params ...string) T {
	t.Helper()
	w := httptest.NewRecorder()
	handler(w, chiCtxWithParams(httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody), params...))
	if w.Code != http.StatusOK {
		t.Fatalf("%s = %d %s", target, w.Code, w.Body)
	}
	var out T
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}

	return out
}

// Standard storage of n GiB a month, in microdollars.
func standardCost(n uint64) uint64 {
	return pricing.MonthlyTotalMicrodollars([]format.TierBreakdown{{TierID: tiers.Standard, Bytes: n * gib}}, pricing.DefaultUSEast1Prices())
}

func standard(objects, n uint64) client.Amount {
	return client.Amount{ObjectCount: objects, TotalBytes: n * gib, MonthlyCostMicrodollars: standardCost(n)}
}

func TestSpaceAPI(t *testing.T) {
	h := newVersionedHandlers(t)
	got := getJSON[client.SpaceResponse](t, h.SpaceAPI, "/api/space?inventory_id="+url.QueryEscape(spaceOlder))
	want := client.SpaceResponse{
		InventoryID: spaceOlder,
		Parts: []client.SpacePart{
			{Prefix: "data/raw/2025/", Own: standard(2, 50), ObjectCount: 2, TotalBytes: 50 * gib},
			{Prefix: "tmp/", Own: standard(1, 20), ObjectCount: 1, TotalBytes: 20 * gib},
			{Prefix: "data/logs/", Own: standard(1, 5), ObjectCount: 1, TotalBytes: 5 * gib},
		},
		Total:    standard(4, 75),
		MinBytes: 75 * gib / 20, Children: 2, LargestChildBytes: 55 * gib,
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("space (-want +got):\n%s", diff)
	}

	got = getJSON[client.SpaceResponse](t, h.SpaceAPI, "/api/space?limit=1&inventory_id="+url.QueryEscape(spaceOlder))
	if len(got.Parts) != 1 || got.Parts[0].Prefix != "data/raw/2025/" || got.Rest != standard(2, 25) {
		t.Errorf("with limit 1: parts %+v, rest %+v", got.Parts, got.Rest)
	}
	if got = getJSON[client.SpaceResponse](t, h.SpaceAPI, "/api/space?prefix=data%2Fraw%2F&inventory_id="+url.QueryEscape(spaceNewer)); !got.AllDirect {
		t.Errorf("parts that are all children aren't said to be: %+v", got)
	}
}

func TestChangesAPI(t *testing.T) {
	h := newVersionedHandlers(t)
	got := getJSON[client.ChangesResponse](t, h.ChangesAPI, "/api/changes?from="+url.QueryEscape(spaceOlder)+"&to="+url.QueryEscape(spaceNewer))
	wantParts := []client.ChangesPart{
		{Prefix: "data/raw/2026/", Status: client.CompareAdded, Own: client.ChangesAmounts{To: standard(1, 30)}, BytesTo: 30 * gib},
		{Prefix: "tmp/", Status: client.CompareRemoved, Own: client.ChangesAmounts{From: standard(1, 20)}, BytesFrom: 20 * gib},
	}
	if diff := cmp.Diff(wantParts, got.Parts); diff != "" {
		t.Errorf("parts (-want +got):\n%s", diff)
	}
	if got.Rest.From != standard(3, 55) || got.Rest.To.TotalBytes != 55*gib || got.Rest.To.MonthlyCostMicrodollars >= standardCost(55) {
		t.Errorf("rest = %+v, want 55 GiB in both runs, cheaper in the newer", got.Rest)
	}
	if !got.HasCost || !got.From.Found || got.From.InventoryID != spaceOlder || got.To.InventoryID != spaceNewer {
		t.Errorf("changes = %+v", got)
	}
	// The log that only changed class is in no part; the sides show it.
	if from, to := got.From.Stats.TierBreakdown, got.To.Stats.TierBreakdown; len(from) != 1 || len(to) != 2 || to[1].TierName != "GLACIER" || to[1].Bytes != 5*gib {
		t.Errorf("classes %+v then %+v, want 5 GiB more in GLACIER", from, to)
	}
	if n := got.From.Stats.Noncurrent; n == nil || *n != standard(2, 30) {
		t.Errorf("noncurrent before = %+v, want 30 GiB in 2 versions", n)
	}
	if c := got.To.Coverage; c == nil || !c.ScannedAt.Equal(scanOf(2).ScannedAt) {
		t.Errorf("coverage = %+v, want the newer run's scan", c)
	}
}

func TestBrowseLevelAPI_CompareWith(t *testing.T) {
	h := newVersionedHandlers(t)
	got := getJSON[client.BrowseResponse](t, h.BrowseLevelAPI,
		"/api/browse?prefix=data%2Fraw%2F&sort=segment&inventory_id="+url.QueryEscape(spaceNewer)+"&compare_with="+url.QueryEscape(spaceOlder))
	raw := standard(2, 50)
	if got.Before == nil || got.Before.InventoryID != spaceOlder || got.Before.Prefix == nil || *got.Before.Prefix != raw || got.Before.Coverage == nil {
		t.Fatalf("before = %+v, want 50 GiB in %s", got.Before, spaceOlder)
	}
	if len(got.Children) != 2 || got.Children[0].Before == nil || *got.Children[0].Before != raw || got.Children[1].Before != nil {
		t.Errorf("children = %+v, want 2025/ unchanged and 2026/ new", got.Children)
	}
	if n := got.Stats.Noncurrent; n == nil || *n != standard(1, 10) {
		t.Errorf("noncurrent = %+v, want 10 GiB", n)
	}
	if b := got.Stats.TierBreakdown; len(b) != 1 || b[0].NoncurrentBytes != 10*gib || b[0].NoncurrentObjectCount != 1 {
		t.Errorf("classes = %+v, want 10 GiB of STANDARD noncurrent", b)
	}
	if got.Direct != nil || got.Before.Direct != nil {
		t.Error("direct objects given although not asked for")
	}
	got = getJSON[client.BrowseResponse](t, h.BrowseLevelAPI,
		"/api/browse?direct=true&prefix=data%2Fraw%2F&inventory_id="+url.QueryEscape(spaceNewer)+"&compare_with="+url.QueryEscape(spaceOlder))
	if got.Direct == nil || *got.Direct != (client.Amount{}) || got.Before.Direct == nil || *got.Before.Direct != (client.Amount{}) {
		t.Errorf("direct = %+v, before %+v, want none in both", got.Direct, got.Before.Direct)
	}
}

// What an inventory lacks is said, not shown as zero.
func TestCoverage_SaysWhatIsMissing(t *testing.T) {
	cases := map[string]struct {
		source     format.Source
		want       *client.Coverage
		noncurrent bool
	}{
		"all versions": {
			source:     scanOf(1),
			want:       &client.Coverage{ScannedAt: scanOf(1).ScannedAt, AllVersions: true, MissingColumns: []string{"IntelligentTieringAccessTier"}},
			noncurrent: true,
		},
		"all versions, not which are current": {
			source: format.Source{AllVersions: true, StorageClass: true, AccessTier: true},
			want:   &client.Coverage{AllVersions: true, MissingColumns: []string{"IsLatest"}},
		},
		"current versions only": {
			source: format.Source{StorageClass: true, AccessTier: true},
			want:   &client.Coverage{},
		},
		"no classes": {
			source: format.Source{},
			want:   &client.Coverage{MissingColumns: []string{"StorageClass", "IntelligentTieringAccessTier"}},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			mgr := inventory.NewCatalog(nil)
			t.Cleanup(func() { _ = mgr.Close() })
			dir := buildTestIndex(t, []costObj{{"a/x", gib, tiers.Standard}}, tc.source.StorageClass, tc.source)
			if err := mgr.Hydrate(t.Context(), inventory.Info{ID: spaceOlder, State: inventory.StateLoaded}, dir); err != nil {
				t.Fatal(err)
			}
			h := newWiredHandlers(t, mgr)
			browse := getJSON[client.BrowseResponse](t, h.BrowseLevelAPI, "/api/browse?inventory_id="+url.QueryEscape(spaceOlder))
			if diff := cmp.Diff(tc.want, browse.Coverage); diff != "" {
				t.Errorf("coverage (-want +got):\n%s", diff)
			}
			if known := browse.Stats.Noncurrent != nil; known != tc.noncurrent {
				t.Errorf("noncurrent known = %v, want %v", known, tc.noncurrent)
			}
		})
	}
}

// An unloaded run keeps its totals in the API, priced as before.
func TestGetInventoryAPI_TotalsOutliveTheIndex(t *testing.T) {
	h := newVersionedHandlers(t)
	get := func() client.Inventory {
		return getJSON[client.Inventory](t, h.GetInventoryAPI, "/api/inventories/x", "id", spaceNewer)
	}
	loaded := get()
	if loaded.Totals == nil || loaded.Totals.TotalBytes != 85*gib || loaded.Totals.CostEstimate == nil || loaded.Totals.Coverage == nil ||
		loaded.Totals.Noncurrent == nil || *loaded.Totals.Noncurrent != standard(1, 10) {
		t.Fatalf("totals = %+v, want 85 GiB, 10 of it noncurrent, priced", loaded.Totals)
	}
	if err := h.ManagerForTest().Unload(t.Context(), spaceNewer); err != nil {
		t.Fatal(err)
	}
	unloaded := get()
	if unloaded.State != client.StateNotLoaded {
		t.Fatalf("state = %s", unloaded.State)
	}
	if diff := cmp.Diff(loaded.Totals, unloaded.Totals); diff != "" {
		t.Errorf("totals changed when unloaded (-loaded +unloaded):\n%s", diff)
	}
}

// A run the source no longer lists stays in the configuration's history
// after it is unloaded, marked gone.
func TestListConfigurationsAPI_KeepsGoneRuns(t *testing.T) {
	h := newOverviewHandlers(t)
	const gone = "src/inv/2020-01-01T00-00Z"
	info := inventory.Info{ID: gone, State: inventory.StateNotLoaded, Totals: &inventory.RunTotals{ObjectCount: 3, TotalBytes: 9}}
	if err := h.ManagerForTest().Hydrate(t.Context(), info, ""); err != nil {
		t.Fatal(err)
	}
	got := getJSON[client.ConfigurationsResponse](t, h.ListConfigurationsAPI, "/api/configurations")
	if len(got.Configurations) != 1 || len(got.Configurations[0].Runs) != len(overviewRuns)+1 {
		t.Fatalf("configurations = %+v, want the listed runs and the gone one", got.Configurations)
	}
	for _, run := range got.Configurations[0].Runs {
		if run.Gone != (run.ID == gone) {
			t.Errorf("%s: gone = %v", run.ID, run.Gone)
		}
		if run.ID == gone && (run.Totals == nil || run.Totals.TotalBytes != 9) {
			t.Errorf("the gone run's totals = %+v, want 9 bytes", run.Totals)
		}
	}
}
