package extsort

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/google/go-cmp/cmp"
)

// sameRow compares rows by what they hold.
func sameRow(a, b PrefixRow) bool {
	return a.Prefix == b.Prefix && a.Depth == b.Depth && a.total() == b.total() && slices.Equal(a.Classes, b.Classes)
}

func sameRows(a, b map[string]PrefixRow) bool { return maps.EqualFunc(a, b, sameRow) }

// TestMergeMatchesTierSums: merging rows of any classes, current and
// noncurrent, adds up every tier, keeps the classes ascending and leaves
// the merged row alone.
func TestMergeMatchesTierSums(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	random := func() (PrefixRow, [tiers.NumSlots][2]uint64) {
		var row PrefixRow
		var want [tiers.NumSlots][2]uint64
		ids := 1 + rng.IntN(4)
		for range 1 + rng.IntN(6) {
			id := tiers.ID(rng.IntN(ids)) * 5
			if rng.IntN(2) == 0 {
				id = tiers.Noncurrent(id)
			}
			count, size := rng.Uint64N(1<<33)+1, rng.Uint64N(1<<50)
			row.AddTier(id, count, size)
			want[id][0] += count
			want[id][1] += size
		}

		return row, want
	}
	var got PrefixRow
	for range 20_000 {
		a, want := random()
		b, more := random()
		var before PrefixRow
		before.copyFrom(&b)
		got.copyFrom(&a)
		got.Merge(&b)
		var sum tiers.ClassStats
		for id := range tiers.NumSlots {
			want[id][0] += more[id][0]
			want[id][1] += more[id][1]
			sum.Count += want[id][0]
			sum.Bytes += want[id][1]
			if id.IsNoncurrent() {
				sum.Old += want[id][0]
				sum.OldBytes += want[id][1]
			}
			if c, s := got.Tier(id); c != want[id][0] || s != want[id][1] {
				t.Fatalf("%+v and %+v: tier %d is (%d, %d), want %v", a, b, id, c, s, want[id])
			}
		}
		sum.Class = got.Class
		if got.total() != sum {
			t.Fatalf("%+v and %+v: totals %+v, want %+v", a, b, got.total(), sum)
		}
		if !slices.IsSortedFunc(got.Classes, func(x, y tiers.ClassStats) int { return int(x.Class) - int(y.Class) }) {
			t.Fatalf("classes out of order: %+v", got.Classes)
		}
		if !sameRow(b, before) {
			t.Fatalf("merging changed the other row: %+v, was %+v", b, before)
		}
	}
}

// TestMergeAllocates: merging rows of one class allocates nothing, nor
// does merging any rows into one that has held as many classes.
func TestMergeAllocates(t *testing.T) {
	var one, old, two PrefixRow
	one.AddTier(tiers.Standard, 1, 1)
	old.AddTier(tiers.Noncurrent(tiers.Standard), 1, 1)
	two.AddTier(tiers.Standard, 1, 1)
	two.AddTier(tiers.GlacierFR, 1, 1)
	for name, other := range map[string]*PrefixRow{"old versions": &old, "two classes": &two} {
		var dst PrefixRow
		dst.copyFrom(&two)
		if n := testing.AllocsPerRun(100, func() {
			dst.copyFrom(&one)
			dst.Merge(other)
		}); n != 0 {
			t.Errorf("%s: %v allocations a merge", name, n)
		}
	}
}

// TestRunRecordBytes: a one-class row takes a byte a field, and
// noncurrent versions add only theirs.
func TestRunRecordBytes(t *testing.T) {
	row := PrefixRow{Depth: 1}
	row.AddTier(tiers.StandardIA, 3, 5)
	want := []byte{0, 0, 2, 1 << tiers.StandardIA, 3, 5}
	if got := encodeRunRecord(nil, "", &row); !bytes.Equal(got, want) {
		t.Errorf("record %x, want %x", got, want)
	}
	row.AddTier(tiers.Noncurrent(tiers.StandardIA), 2, 7)
	want = []byte{0, 0, 3, 1 << tiers.StandardIA, 5, 2, 5, 7}
	if got := encodeRunRecord(nil, "", &row); !bytes.Equal(got, want) {
		t.Errorf("record with noncurrent versions %x, want %x", got, want)
	}
}

// TestBuildWithNoncurrentVersions: rows with noncurrent versions, spilled
// and merged, give an index whose classes hold them; without a storage
// class column it tells only current from noncurrent.
func TestBuildWithNoncurrentVersions(t *testing.T) {
	oldIA := tiers.Noncurrent(tiers.StandardIA)
	objects := []struct {
		key  string
		size uint64
		tier tiers.ID
	}{
		{"a/1", 1, tiers.Standard},
		{"a/1", 2, tiers.Noncurrent(tiers.Standard)},
		{"a/1", 4, oldIA},
		{"b/2", 8, tiers.Noncurrent(tiers.Standard)},
		{"c/3", 16, tiers.StandardIA},
	}
	for _, classes := range []bool{true, false} {
		dir := filepath.Join(t.TempDir(), "index")
		b, err := NewIndexBuilder(dir, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		var aggs [2]*Aggregator
		var mask uint64
		for i := range aggs {
			aggs[i] = NewAggregator(0, 0)
			for j := i; j < len(objects); j += len(aggs) {
				tier := objects[j].tier
				if !classes {
					tier = tiers.Standard
					if objects[j].tier.IsNoncurrent() {
						tier = tiers.Noncurrent(tier)
					}
				}
				aggs[i].AddObject(objects[j].key, objects[j].size, tier)
			}
			mask |= aggs[i].TierMask()
		}
		if err := b.SetPresentTiers(tierIDsFromMask(mask)); err != nil {
			t.Fatal(err)
		}
		if !classes {
			b.OmitTiers()
		}
		merged, err := newMergeIterator(append(aggs[0].runSources(), aggs[1].runSources()...))
		if err != nil {
			t.Fatal(err)
		}
		for {
			row, err := merged.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := b.Add(row); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Finalize(); err != nil {
			t.Fatal(err)
		}
		checkNoncurrentIndex(t, dir, classes)
	}
}

func checkNoncurrentIndex(t *testing.T, dir string, classes bool) {
	t.Helper()
	core, err := format.OpenCoreStats(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer core.Close()
	tr, err := format.OpenTierStats(dir, core)
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	std := format.TierBreakdown{TierID: tiers.Standard, TierName: "STANDARD"}
	ia := format.TierBreakdown{TierID: tiers.StandardIA, TierName: "STANDARD_IA"}
	with := func(b format.TierBreakdown, count, size, oldCount, oldSize uint64) format.TierBreakdown {
		b.ObjectCount, b.Bytes, b.NoncurrentCount, b.NoncurrentBytes = count, size, oldCount, oldSize

		return b
	}
	// The root, then a/, b/ and c/.
	want := [][]format.TierBreakdown{
		{with(std, 3, 11, 2, 10), with(ia, 2, 20, 1, 4)},
		{with(std, 2, 3, 1, 2), with(ia, 1, 4, 1, 4)},
		{with(std, 1, 8, 1, 8)},
		{with(ia, 1, 16, 0, 0)},
	}
	for pos, w := range want {
		var oldCount, oldSize uint64
		for _, b := range w {
			oldCount += b.NoncurrentCount
			oldSize += b.NoncurrentBytes
		}
		if !classes {
			w = nil
		}
		if diff := cmp.Diff(w, tr.Breakdown(uint64(pos))); diff != "" {
			t.Errorf("classes=%v row %d (-want +got):\n%s", classes, pos, diff)
		}
		if c, s := tr.Noncurrent(uint64(pos)); c != oldCount || s != oldSize {
			t.Errorf("classes=%v row %d: noncurrent (%d, %d), want (%d, %d)", classes, pos, c, s, oldCount, oldSize)
		}
	}
}
