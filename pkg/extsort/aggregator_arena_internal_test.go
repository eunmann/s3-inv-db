package extsort

import (
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/tiers"
	gocmp "github.com/google/go-cmp/cmp"
)

// Keys as long as S3 allows, one segment or all slashes, beside short
// ones; through the node table, an ordered segment and its mapping,
// Drain and a run written from the nodes both add up to a direct count,
// and a spill reuses the chunks.
func TestAggregatorLongSegments(t *testing.T) {
	long := []string{
		strings.Repeat("a", maxKeyBytes-1) + "/",
		strings.Repeat("a", maxKeyBytes-2) + "/",
		strings.Repeat("b", maxKeyBytes-1) + "/",
		strings.Repeat("/", maxKeyBytes),
	}
	rng := rand.New(rand.NewPCG(9, 10))
	keys := pathTestKeys(rng, 4000)
	for i := range keys {
		if i%50 == 0 {
			keys[i] = long[rng.IntN(len(long))]
		}
	}
	sorted := slices.Clone(keys)
	slices.Sort(sorted)
	tierOf := func(i int) tiers.ID { return tiers.ID(i % int(tiers.NumSlots)) }
	for name, order := range map[string][]string{"random": keys, "sorted": sorted} {
		want := referenceAggregateTiers(order, 0, tierOf)
		for _, viaRun := range []bool{false, true} {
			agg := NewAggregator(0, 0)
			got := map[string]PrefixRow{}
			for round := range 2 {
				for i, k := range order {
					if i%1000 == 0 {
						agg.StartSegment()
					}
					agg.AddObject(k, uint64(len(k)+i), tierOf(i))
				}
				checkAggregatorAccounting(t, agg)
				chunks := agg.segs.inUse
				if round == 0 {
					var rows []*PrefixRow
					if viaRun {
						rows = memRunRows(t, agg)
					} else {
						rows = agg.Drain()
					}
					mergeRows(got, rows)
					if !sameRows(want, got) {
						t.Fatalf("%s viaRun=%v (-reference +aggregator):\n%s", name, viaRun, gocmp.Diff(want, got))
					}
					continue
				}
				if held := len(agg.segs.chunks); held != chunks {
					t.Errorf("%s: the same keys again take %d chunks of %d held", name, chunks, held)
				}
			}
		}
	}
}

// memRunRows writes agg's rows as a memory run and reads them back.
func memRunRows(t *testing.T, agg *Aggregator) []*PrefixRow {
	t.Helper()
	w := newMemRunWriter()
	if _, err := agg.writeRun(&w.enc); err != nil {
		t.Fatalf("writeRun: %v", err)
	}
	run := w.finish()
	var rows []*PrefixRow
	for {
		row := &PrefixRow{}
		_, err := run.readNext(row)
		if errors.Is(err, io.EOF) {
			return rows
		}
		if err != nil {
			t.Fatalf("read memory run: %v", err)
		}
		rows = append(rows, row)
	}
}

// Full reports the aggregator full while one more key of any length S3
// allows still fits under both 32-bit limits, nodes and key chunks.
func TestAggregatorFullLeavesRoomForAKey(t *testing.T) {
	const maxKey = maxKeyBytes
	if aggNodeLimit+maxKey+1 >= deadNode {
		t.Errorf("Full at %d nodes leaves no room for a key's %d below %d", aggNodeLimit, maxKey+1, deadNode)
	}
	// A key of slashes alone has the most segments; each takes a header.
	if keyBytes := maxKey * (nodeKeyHeader + 1); arenaChunkLimit+keyBytes/segmentArenaChunk+1 >= maxArenaChunks {
		t.Errorf("Full at %d chunks leaves no room for a key's %d bytes", arenaChunkLimit, keyBytes)
	}
	// Settling a path as deep as a key allows grows each node's block to
	// one of every class: five blocks, each after skipping a slab's end.
	if entries := (maxKey + 1) * 5 * 2 * int(tiers.NumTiers); blockLimit+entries >= math.MaxUint32 {
		t.Errorf("Full at %d block entries leaves no room for a path's %d", blockLimit, entries)
	}
	agg := NewAggregator(0, 0)
	if agg.Full() {
		t.Fatal("a new aggregator is full")
	}
	agg.used = aggNodeLimit
	if !agg.Full() {
		t.Errorf("not full at %d nodes", agg.used)
	}
	agg.used, agg.segs.inUse = 0, arenaChunkLimit
	if !agg.Full() {
		t.Errorf("not full at %d key chunks", agg.segs.inUse)
	}
	agg.segs.inUse, agg.blocksUsed = 0, blockLimit
	if !agg.Full() {
		t.Errorf("not full at %d block entries", agg.blocksUsed)
	}
	agg.blocksUsed, agg.objects = 0, math.MaxUint32-1
	if agg.Full() {
		t.Errorf("full at %d objects", agg.objects)
	}
	agg.objects++
	if !agg.Full() {
		t.Errorf("not full at %d objects", agg.objects)
	}
}

// TestAggregatorSpillsAtItsObjectLimit: spilling whenever Full says a
// node's 32-bit counts may be used up, and merging the spills, gives
// every prefix's exact counts.
func TestAggregatorSpillsAtItsObjectLimit(t *testing.T) {
	keys := pathTestKeys(rand.New(rand.NewPCG(3, 9)), 500)
	tierOf := func(i int) tiers.ID { return tiers.ID(i * 7 % int(tiers.NumSlots)) }
	for _, limit := range []uint32{1, 2, 97} {
		agg := NewAggregator(0, 0)
		agg.maxObjects = limit
		got := map[string]PrefixRow{}
		spills := 0
		for i, k := range keys {
			agg.AddObject(k, uint64(len(k)+i), tierOf(i))
			if agg.Full() {
				mergeRows(got, memRunRows(t, agg))
				spills++
			}
		}
		mergeRows(got, memRunRows(t, agg))
		if want := len(keys) / int(limit); spills != want {
			t.Errorf("limit %d: %d spills, want %d", limit, spills, want)
		}
		if want := referenceAggregateTiers(keys, 0, tierOf); !sameRows(want, got) {
			t.Errorf("limit %d (-reference +aggregator):\n%s", limit, gocmp.Diff(want, got))
		}
	}
}

// TestAggregatorCountsPast32Bits: nodes at the most a 32-bit count
// holds, of one class and of several, spill and merge to 64-bit sums.
func TestAggregatorCountsPast32Bits(t *testing.T) {
	const most = math.MaxUint32
	sources := make([]runSource, 0, 3)
	for range cap(sources) {
		agg := NewAggregator(0, 0)
		agg.AddObject("a/x", 5, tiers.Noncurrent(tiers.Standard))
		agg.AddObject("a/x", 5, tiers.GlacierFR)
		agg.AddObject("b/x", 5, tiers.Standard)
		root, a, b := agg.node(0), agg.node(1), agg.node(2)
		for _, n := range []*aggNode{root, a} {
			agg.block(n)[0] = classTotals{bytes: 1 << 60, oldBytes: 1 << 59, count: most, old: most - 1}
			agg.block(n)[1] = classTotals{bytes: 7, count: most}
		}
		b.count, b.old, b.bytes, b.oldBytes = most, most, 1<<60, 1<<60
		w := newMemRunWriter()
		if _, err := agg.writeRun(&w.enc); err != nil {
			t.Fatal(err)
		}
		sources = append(sources, w.finish())
	}
	rows, err := drainMerge(sources)
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		prefix      string
		tier        tiers.ID
		count, size uint64
	}{
		{"", tiers.Standard, 3, 3 << 59},
		{"", tiers.Noncurrent(tiers.Standard), 3 * (most - 1), 3 << 59},
		{"", tiers.GlacierFR, 3 * most, 21},
		{"a/", tiers.Standard, 3, 3 << 59},
		{"a/", tiers.Noncurrent(tiers.Standard), 3 * (most - 1), 3 << 59},
		{"b/", tiers.Noncurrent(tiers.Standard), 3 * most, 3 << 60},
		{"b/", tiers.Standard, 0, 0},
	}
	for _, w := range want {
		i := slices.IndexFunc(rows, func(r PrefixRow) bool { return r.Prefix == w.prefix })
		if i < 0 {
			t.Fatalf("no row %q", w.prefix)
		}
		if count, size := rows[i].Tier(w.tier); count != w.count || size != w.size {
			t.Errorf("%q tier %d: %d objects, %d bytes, want %d, %d", w.prefix, w.tier, count, size, w.count, w.size)
		}
	}
}

// TestAggregatorRefusesLongKeys: a key the node's fields can't describe
// is never aggregated under a wrong length.
func TestAggregatorRefusesLongKeys(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("a key longer than S3 allows was added")
		}
	}()
	NewAggregator(0, 0).AddObject(strings.Repeat("k", maxKeyBytes+1), 1, tiers.Standard)
}
