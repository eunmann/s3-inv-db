package indexread_test

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/google/go-cmp/cmp"
)

// A prefix's direct objects are the ones no child prefix holds, by tier,
// zero-byte objects included.
func TestDirectObjects(t *testing.T) {
	agg := extsort.NewAggregator(16, 0)
	for _, o := range []struct {
		key  string
		size uint64
		tier tiers.ID
	}{
		{"top", 7, tiers.Standard},
		{"empty", 0, tiers.GlacierFR},
		{"a/x", 1, tiers.Standard},
		{"a/y", 2, tiers.DeepArchive},
		{"a/b/z", 4, tiers.Standard},
		{"c/d/e", 8, tiers.Standard},
	} {
		agg.AddObject(o.key, o.size, o.tier)
	}
	rows := agg.Drain()
	extsort.SortPrefixRows(rows)
	dir := filepath.Join(t.TempDir(), "index")
	b, err := extsort.NewIndexBuilder(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if err := b.Add(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Finalize(); err != nil {
		t.Fatal(err)
	}
	idx, err := indexread.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()

	tier := func(id tiers.ID, count, bytes uint64) indexread.TierBreakdown {
		return indexread.TierBreakdown{TierID: id, TierName: tiers.AllTiers()[id].Name, ObjectCount: count, Bytes: bytes}
	}
	for prefix, want := range map[string]indexread.Direct{
		"": {
			Stats: indexread.Stats{ObjectCount: 2, TotalBytes: 7},
			Tiers: []indexread.TierBreakdown{tier(tiers.Standard, 1, 7), tier(tiers.GlacierFR, 1, 0)},
		},
		"a/": {
			Stats: indexread.Stats{ObjectCount: 2, TotalBytes: 3},
			Tiers: []indexread.TierBreakdown{tier(tiers.Standard, 1, 1), tier(tiers.DeepArchive, 1, 2)},
		},
		"a/b/": {Stats: indexread.Stats{ObjectCount: 1, TotalBytes: 4}, Tiers: []indexread.TierBreakdown{tier(tiers.Standard, 1, 4)}},
		"c/":   {},
	} {
		pos, ok := idx.Lookup(prefix)
		if !ok {
			t.Fatalf("no prefix %q", prefix)
		}
		got, err := idx.DirectObjects(pos)
		if err != nil {
			t.Fatalf("%q: %v", prefix, err)
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("%q (-want +got):\n%s", prefix, diff)
		}
	}
}

func TestDirectObjects_RejectsADamagedChildRange(t *testing.T) {
	dir := setupTestIndex(t)
	if err := buildIndexFromCSV(t, dir, "Key,Size\na/x/1,1\nb/z/3,3\n"); err != nil {
		t.Fatal(err)
	}
	setChildStart(t, dir, 2, 9)
	idx, err := indexread.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	if d, err := idx.DirectObjects(1); !errors.Is(err, indexread.ErrIndexInconsistent) {
		t.Errorf("DirectObjects = %+v, %v; want ErrIndexInconsistent", d, err)
	}
}
