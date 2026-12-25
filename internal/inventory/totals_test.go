package inventory_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/google/go-cmp/cmp"
)

var errBuildBoom = errors.New("boom")

// buildVersionedIndex is an index of a versioned bucket: 100 current and
// 40 noncurrent STANDARD bytes, 7 noncurrent GLACIER ones.
func buildVersionedIndex(t *testing.T, source format.Source) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "index")
	agg := extsort.NewAggregator(8, 0)
	agg.AddObject("a/x", 100, tiers.Standard)
	agg.AddObject("a/x", 40, tiers.Noncurrent(tiers.Standard))
	agg.AddObject("b/y", 7, tiers.Noncurrent(tiers.GlacierFR))
	rows := agg.Drain()
	extsort.SortPrefixRows(rows)
	b, err := extsort.NewIndexBuilder(dir, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b.SetSource(source)
	if err := b.SetPresentTiers(agg.PresentTiers()); err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if err := b.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Finalize(); err != nil {
		t.Fatal(err)
	}

	return dir
}

// A run's totals stay after it is unloaded, evicted or fails to load
// again, and across a restart, and go when the run is removed.
func TestCatalog_KeepsRunTotals(t *testing.T) {
	ctx := t.Context()
	source := format.Source{Bucket: "src", ScannedAt: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), AllVersions: true, IsLatest: true, StorageClass: true}
	want := &inventory.RunTotals{
		ObjectCount: 3, TotalBytes: 147,
		Tiers: []format.TierBreakdown{
			{TierID: tiers.Standard, TierName: "STANDARD", ObjectCount: 2, Bytes: 140, NoncurrentCount: 1, NoncurrentBytes: 40},
			{TierID: tiers.GlacierFR, TierName: "GLACIER", ObjectCount: 1, Bytes: 7, NoncurrentCount: 1, NoncurrentBytes: 7},
		},
		Noncurrent: &indexread.Stats{ObjectCount: 2, TotalBytes: 47},
		Source:     &source,
	}
	store := openStore(t)
	c := inventory.NewCatalog(store)
	t.Cleanup(func() { _ = c.Close() })
	const id = inventory.ID("src/inv/2026-10-01T00-00Z")
	if err := c.Register(ctx, id, "inv", buildVersionedIndex(t, source)); err != nil {
		t.Fatal(err)
	}
	check := func(when string) {
		t.Helper()
		held, _ := c.Get(id)
		kept, err := store.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		for where, got := range map[string]*inventory.RunTotals{"catalog": held.Totals, "store": kept.Totals} {
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("%s, in the %s (-want +got):\n%s", when, where, diff)
			}
		}
	}
	if info, _ := c.Get(id); info.Totals != nil {
		t.Errorf("before its first load a run has totals %+v", info.Totals)
	}
	if err := c.AutoLoad(ctx, id, func(_ context.Context, info inventory.Info) (string, error) { return info.Path, nil }); err != nil {
		t.Fatal(err)
	}
	check("loaded")
	if err := c.EvictForBudget(ctx, id); err != nil {
		t.Fatal(err)
	}
	check("evicted")
	if err := c.LoadWith(ctx, id, func(context.Context, inventory.Info) (string, error) { return "", errBuildBoom }); err == nil {
		t.Fatal("the failing build loaded")
	}
	check("after a failed load")

	kept, err := store.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	restarted := inventory.NewCatalog(store)
	if err := restarted.Hydrate(ctx, kept, ""); err != nil {
		t.Fatal(err)
	}
	c = restarted
	check("restarted")
	if err := c.Remove(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(ctx, id); err == nil {
		t.Error("removing the run left its totals")
	}
}

// A run loaded before totals were kept gets them when it is restored.
func TestCatalog_HydrateFillsRunTotals(t *testing.T) {
	c := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = c.Close() })
	info := inventory.Info{ID: "src/inv/r", State: inventory.StateLoaded}
	if err := c.Hydrate(t.Context(), info, buildVersionedIndex(t, format.Source{})); err != nil {
		t.Fatal(err)
	}
	got, _ := c.Get(info.ID)
	if got.Totals == nil || got.Totals.TotalBytes != 147 || got.Totals.Noncurrent != nil {
		t.Errorf("totals = %+v, want 147 bytes and the noncurrent part unknown", got.Totals)
	}
}
