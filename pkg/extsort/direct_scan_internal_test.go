package extsort

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

// scanRow is a row of an inventory: one version of an object.
type scanRow struct {
	key  string
	size uint64
	// tier is the class S3 lists, before Resolve.
	tier tiers.ID
	old  bool
}

// scanShapes are the inventories whose builds must equal a direct scan:
// what classes prefixes hold, and which of those hold old versions.
//

var scanShapes = map[string]func(rng *rand.Rand, r scanRow) []scanRow{
	"one class": func(_ *rand.Rand, r scanRow) []scanRow { return []scanRow{r} },
	"one class, old versions": func(rng *rand.Rand, r scanRow) []scanRow {
		return []scanRow{r, r.version(rng, r.tier)}
	},
	"two classes, old versions": func(rng *rand.Rand, r scanRow) []scanRow {
		r.tier = []tiers.ID{tiers.Standard, tiers.StandardIA}[rng.IntN(2)]

		return []scanRow{r, r.version(rng, r.tier)}
	},
	"old versions in GLACIER": func(rng *rand.Rand, r scanRow) []scanRow {
		return []scanRow{r, r.version(rng, tiers.GlacierFR)}
	},
	"only old versions": func(rng *rand.Rand, r scanRow) []scanRow {
		return []scanRow{r.version(rng, r.tier), r.version(rng, r.tier)}
	},
	"many classes": func(rng *rand.Rand, r scanRow) []scanRow {
		return []scanRow{r.version(rng, tiers.ID(rng.IntN(int(tiers.NumTiers)))).latest()}
	},
	"many classes, some old versions": func(rng *rand.Rand, r scanRow) []scanRow {
		older := rng.IntN(4)
		out := append(make([]scanRow, 0, 1+older), r)
		for range older {
			out = append(out, r.version(rng, tiers.ID(rng.IntN(int(tiers.NumTiers)))))
		}

		return out
	},
	"IA around 128 KiB": func(rng *rand.Rand, r scanRow) []scanRow {
		r.tier = []tiers.ID{tiers.StandardIA, tiers.OneZoneIA, tiers.GlacierIR, tiers.ITFrequent}[rng.IntN(4)]
		r.size = tiers.SmallObjectThresholdBytes - 1 + rng.Uint64N(3)
		v := r.version(rng, r.tier)
		v.size = tiers.SmallObjectThresholdBytes - 1 + rng.Uint64N(3)

		return []scanRow{r, v}
	},
}

// version returns an older version of r, of any size, in class tier.
func (r scanRow) version(rng *rand.Rand, tier tiers.ID) scanRow {
	r.size, r.tier, r.old = rng.Uint64N(1<<(1+rng.UintN(40))), tier, true

	return r
}

func (r scanRow) latest() scanRow {
	r.old = false

	return r
}

type scanTotals struct {
	stats   indexread.Stats
	classes [tiers.NumTiers]format.TierBreakdown
}

// scan adds up every prefix's rows directly.
func scan(rows []scanRow) map[string]*scanTotals {
	want := map[string]*scanTotals{}
	add := func(prefix string, r scanRow) {
		w := want[prefix]
		if w == nil {
			w = &scanTotals{}
			want[prefix] = w
		}
		w.stats.ObjectCount++
		w.stats.TotalBytes += r.size
		id := tiers.Resolve(r.tier, r.size)
		c := &w.classes[id]
		c.TierID, c.TierName = id, tiers.AllTiers()[id].Name
		c.ObjectCount++
		c.Bytes += r.size
		if r.old {
			c.NoncurrentCount++
			c.NoncurrentBytes += r.size
		}
	}
	for _, r := range rows {
		add("", r)
		for i := range r.key {
			if r.key[i] == '/' {
				add(r.key[:i+1], r)
			}
		}
	}

	return want
}

// buildScanRows builds an index of rows, spilling at every maxObjects of
// them to files and to memory in turn, and merging the files in rounds.
func buildScanRows(t *testing.T, rows []scanRow, maxObjects uint32, workers int) string {
	t.Helper()
	temp, out := t.TempDir(), filepath.Join(t.TempDir(), "index")
	agg := NewAggregator(0, 0)
	agg.maxObjects = maxObjects
	var files []string
	var inMemory []*memRun
	spill := func() {
		if (len(files)+len(inMemory))%3 == 2 {
			w := newMemRunWriter()
			if _, err := agg.writeRun(&w.enc); err != nil {
				t.Fatal(err)
			}
			inMemory = append(inMemory, w.finish())

			return
		}
		path, err := flushAggregatorToRun(agg, temp, len(files))
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, path)
	}
	var mask uint64
	for _, r := range rows {
		id := tiers.Resolve(r.tier, r.size)
		if r.old {
			id = tiers.Noncurrent(id)
		}
		agg.AddObject(r.key, r.size, id)
		if agg.Full() {
			mask |= agg.TierMask()
			spill()
		}
	}
	mask |= agg.TierMask()
	spill()

	merger := NewParallelMerger(ParallelMergeConfig{TempDir: temp, MaxFanIn: 4, FinalFanIn: 4, NumWorkers: 2})
	merged, cleanup, err := merger.mergeAllToIterator(context.WithoutCancel(t.Context()), files, inMemory)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewIndexBuilder(out, temp)
	if err != nil {
		t.Fatal(err)
	}
	b.replayWorkers = workers
	b.spool.markEvery = 64
	b.SetSource(format.Source{AllVersions: true, IsLatest: true, StorageClass: true})
	if err := b.SetPresentTiers(tierIDsFromMask(mask)); err != nil {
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
	if err := cleanup(); err != nil {
		t.Fatal(err)
	}
	if err := b.Finalize(); err != nil {
		t.Fatal(err)
	}

	return out
}

// TestBuildMatchesDirectScan: whatever classes and old versions prefixes
// hold, spilled anywhere and merged in rounds, every prefix's totals,
// classes and noncurrent versions equal a direct scan of the rows.
func TestBuildMatchesDirectScan(t *testing.T) {
	const objects = 3000
	for name, versions := range scanShapes {
		rng := rand.New(rand.NewPCG(5, uint64(len(name))))
		rows := make([]scanRow, 0, 4*objects)
		for i := range objects {
			dirs := make([]string, 0, 4)
			for range 1 + rng.IntN(4) {
				dirs = append(dirs, fmt.Sprintf("d%d", rng.IntN(12)))
			}
			rows = append(rows, versions(rng, scanRow{
				key: fmt.Sprintf("%s/o%d", strings.Join(dirs, "/"), i), size: rng.Uint64N(1 << (1 + rng.UintN(40))), tier: tiers.Standard,
			})...)
		}
		rng.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
		want := scan(rows)
		for _, workers := range []int{1, 3} {
			t.Run(fmt.Sprintf("%s/workers=%d", name, workers), func(t *testing.T) {
				checkScan(t, buildScanRows(t, rows, 400, workers), want)
			})
		}
	}
}

func checkScan(t *testing.T, dir string, want map[string]*scanTotals) {
	t.Helper()
	idx, err := indexread.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	if idx.Count() != uint64(len(want)) {
		t.Errorf("%d prefixes, want %d", idx.Count(), len(want))
	}
	for prefix, w := range want {
		pos, ok := idx.Lookup(prefix)
		if !ok {
			t.Fatalf("prefix %q missing", prefix)
		}
		if got := idx.Stats(pos); got.ObjectCount != w.stats.ObjectCount || got.TotalBytes != w.stats.TotalBytes {
			t.Fatalf("%q: %+v, want %+v", prefix, got, w.stats)
		}
		var list []format.TierBreakdown
		var old indexread.Stats
		for id := range w.classes {
			c := &w.classes[id]
			if c.ObjectCount > 0 {
				list = append(list, *c)
				old.ObjectCount += c.NoncurrentCount
				old.TotalBytes += c.NoncurrentBytes
			}
		}
		if diff := cmp.Diff(list, idx.TierBreakdown(pos), cmpopts.EquateEmpty()); diff != "" {
			t.Fatalf("%q (-scan +index):\n%s", prefix, diff)
		}
		if got, ok := idx.Noncurrent(pos); !ok || got != old {
			t.Fatalf("%q: noncurrent %+v, %v; want %+v", prefix, got, ok, old)
		}
	}
}
