package extsort

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"path/filepath"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	gocmp "github.com/google/go-cmp/cmp"
)

// addTierStats adds count objects of size bytes in tier id, current or
// noncurrent, to a row that shares its Old with no other.
func addTierStats(row *PrefixRow, id tiers.ID, count, size uint64) {
	row.Count += count
	row.TotalBytes += size
	if !id.IsNoncurrent() {
		row.TierCounts[id] += count
		row.TierBytes[id] += size

		return
	}
	if row.Old == nil {
		row.Old = new(tiers.Stats)
	}
	row.Old.Counts[id.Class()] += count
	row.Old.Bytes[id.Class()] += size
}

// sameRow compares rows by what they hold, their noncurrent stats too.
func sameRow(a, b PrefixRow) bool {
	if (a.Old == nil) != (b.Old == nil) || a.Old != nil && *a.Old != *b.Old {
		return false
	}
	a.Old, b.Old = nil, nil

	return a == b
}

func sameRows(a, b map[string]PrefixRow) bool { return maps.EqualFunc(a, b, sameRow) }

// TestMergeLeavesSharedOldAlone: a row's copies share its noncurrent
// stats, so merging into one must not change another.
func TestMergeLeavesSharedOldAlone(t *testing.T) {
	var a, b PrefixRow
	old := tiers.Noncurrent(tiers.Standard)
	addTierStats(&a, old, 1, 10)
	addTierStats(&b, old, 2, 30)
	kept, other := a, b
	a.Merge(&b)
	if a.Count != 3 || a.TotalBytes != 40 || a.Old.Counts[tiers.Standard] != 3 || a.Old.Bytes[tiers.Standard] != 40 {
		t.Errorf("merged %+v, old %+v", a, *a.Old)
	}
	if kept.Old.Counts[tiers.Standard] != 1 || other.Old.Counts[tiers.Standard] != 2 {
		t.Errorf("merging changed the rows' copies: %+v, %+v", *kept.Old, *other.Old)
	}
	var none PrefixRow
	none.Merge(&kept)
	none.Merge(&kept)
	if kept.Old.Counts[tiers.Standard] != 1 || none.Old.Counts[tiers.Standard] != 2 {
		t.Errorf("a row that took another's noncurrent stats shares them: %+v, %+v", *kept.Old, *none.Old)
	}
}

// TestRunRecordWithoutNoncurrentIsUnchanged: a run of an inventory
// without noncurrent versions takes the bytes it took before they had a
// place: here a one-tier row's six.
func TestRunRecordWithoutNoncurrentIsUnchanged(t *testing.T) {
	row := PrefixRow{Depth: 1}
	addTierStats(&row, tiers.StandardIA, 3, 5)
	want := []byte{0, 0, 1, 1 << tiers.StandardIA, 3, 5}
	if got := encodeRunRecord(nil, "", &row); !bytes.Equal(got, want) {
		t.Errorf("record %x, want %x", got, want)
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
		if diff := gocmp.Diff(w, tr.Breakdown(uint64(pos))); diff != "" {
			t.Errorf("classes=%v row %d (-want +got):\n%s", classes, pos, diff)
		}
		if c, s := tr.Noncurrent(uint64(pos)); c != oldCount || s != oldSize {
			t.Errorf("classes=%v row %d: noncurrent (%d, %d), want (%d, %d)", classes, pos, c, s, oldCount, oldSize)
		}
	}
}
