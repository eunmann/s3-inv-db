package indexread_test

import (
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/benchutil"
	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
)

func readHeaderCount(path string) uint64 {
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer f.Close()
	hb := make([]byte, format.HeaderSize)
	if _, err := f.ReadAt(hb, 0); err != nil {
		return 0
	}
	h, err := format.DecodeHeader(hb)
	if err != nil {
		return 0
	}
	return h.Count
}

// BenchmarkGrid sweeps the (shape × tier_dist × size_dist) grid and
// emits per-cell custom metrics so benchstat can diff disk and query
// effects of a format change across all cells in one pass.
//
// Per cell custom metrics:
//
//	Bpp_total                — sum of every file under the index dir
//	Bpp_tier, Bpp_tier_*     — per-prefix bytes for all / each tier_stats/ file
//	Bpp_core                 — per-prefix bytes for core_stats.bin
//	Bpp_fpp                  — per-prefix bytes for mph_slots.bin
//	Bpp_prefix_tree          — per-prefix bytes for prefix_tree.bin
//	Bpp_depth_offsets        — per-prefix bytes for depth_offsets.u64
//	Bpp_depth_blocks         — per-prefix bytes for depth_blocks.u64
//	n_prefixes               — total prefix count after aggregation
//
// Inner sub-benchmarks time each query path on the same built index:
//
//	disk   — single-iteration timer; only the metrics matter
//	lookup — warm prefix-string lookup
//	stats  — warm StatsForPrefix
//	prefix — warm pos→string
//	tierbd — warm per-prefix tier breakdown
//	browse — warm Browse over a real depth-1 child set
//
// Toggles:
//
//	S3INV_GRID_N         — objects per cell (default 100_000)
//	S3INV_GRID_SHAPES    — comma-separated subset
//	S3INV_GRID_TIERS     — comma-separated subset
//	S3INV_GRID_SIZES     — comma-separated subset
//
// BenchmarkGridDisk emits only the per-file disk metrics. One build
// per cell, no query setup — fast enough to iterate on format changes
// (typically ~30s for the full 100-cell grid at n=100K).
//
//	go test -bench=BenchmarkGridDisk -benchtime=1x ./pkg/indexread/
func BenchmarkGridDisk(b *testing.B) {
	benchutil.SilenceZerolog(b)
	n := envInt("S3INV_GRID_N", 100_000)
	for _, shape := range filterStr(benchutil.TreeShapes(), os.Getenv("S3INV_GRID_SHAPES")) {
		for _, td := range filterTier(benchutil.TierDistributions(), os.Getenv("S3INV_GRID_TIERS")) {
			for _, sd := range filterSize(benchutil.SizeDistributions(), os.Getenv("S3INV_GRID_SIZES")) {
				name := fmt.Sprintf("shape=%s/tier=%s/size=%s", shape, td.Name, sd.Name)
				b.Run(name, func(b *testing.B) {
					spec := benchutil.GridSpec{
						Shape: shape, Tier: td, Size: sd, N: n, Seed: benchutil.BenchmarkSeed,
					}
					dir := buildGridIndex(b, spec)
					defer os.RemoveAll(dir)
					files := walkDirSizes(b, dir)
					nPx := readPrefixCount(b, dir, files)
					for range b.N {
						reportFileMetrics(b, files, nPx)
					}
				})
			}
		}
	}
}

// BenchmarkGridQuery emits per-cell query latencies (warm Lookup,
// StatsForPrefix, PrefixString, TierBreakdown, Browse). Setup picks
// only a small sample of queries to keep per-cell overhead bounded.
//
//	go test -bench=BenchmarkGridQuery -benchtime=20ms ./pkg/indexread/
func BenchmarkGridQuery(b *testing.B) {
	benchutil.SilenceZerolog(b)
	n := envInt("S3INV_GRID_N", 100_000)
	for _, shape := range filterStr(benchutil.TreeShapes(), os.Getenv("S3INV_GRID_SHAPES")) {
		for _, td := range filterTier(benchutil.TierDistributions(), os.Getenv("S3INV_GRID_TIERS")) {
			for _, sd := range filterSize(benchutil.SizeDistributions(), os.Getenv("S3INV_GRID_SIZES")) {
				name := fmt.Sprintf("shape=%s/tier=%s/size=%s", shape, td.Name, sd.Name)
				b.Run(name, func(b *testing.B) {
					spec := benchutil.GridSpec{
						Shape: shape, Tier: td, Size: sd, N: n, Seed: benchutil.BenchmarkSeed,
					}
					runGridQueryCell(b, spec)
				})
			}
		}
	}
}

func runGridQueryCell(b *testing.B, spec benchutil.GridSpec) {
	b.Helper()
	dir := buildGridIndex(b, spec)
	defer os.RemoveAll(dir)
	files := walkDirSizes(b, dir)
	nPx := readPrefixCount(b, dir, files)

	idx, err := indexread.Open(dir)
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	// The cold sub-benchmarks replace idx with a reopened index.
	defer func() { _ = idx.Close() }()

	queries, positions := pickGridQueries(b, idx, nPx, 200)
	kids := pickLargestDepthOneSubtreeCapped(idx, queries, 20)

	b.Run("lookup", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		b.ResetTimer()
		for i := range b.N {
			_, _ = idx.Lookup(queries[i%len(queries)])
		}
	})
	b.Run("stats", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		b.ResetTimer()
		for i := range b.N {
			_, _ = idx.StatsForPrefix(queries[i%len(queries)])
		}
	})
	b.Run("stats_by_pos", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		if len(positions) == 0 {
			b.Skip("no positions")
		}
		b.ResetTimer()
		for i := range b.N {
			_ = idx.Stats(positions[i%len(positions)])
		}
	})
	b.Run("descendants", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		if len(positions) == 0 {
			b.Skip("no positions")
		}
		b.ResetTimer()
		for i := range b.N {
			_, _ = idx.DescendantsAtDepth(positions[i%len(positions)], 1)
		}
	})
	b.Run("prefix", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		if len(positions) == 0 {
			b.Skip("no positions")
		}
		b.ResetTimer()
		for i := range b.N {
			_, _ = idx.PrefixString(positions[i%len(positions)])
		}
	})
	b.Run("tierbd", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		if len(positions) == 0 {
			b.Skip("no positions")
		}
		b.ResetTimer()
		for i := range b.N {
			_ = idx.TierBreakdown(positions[i%len(positions)])
		}
	})
	b.Run(fmt.Sprintf("browse/kids=%d", len(kids)), func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		if len(kids) == 0 {
			b.Skip("no children")
		}
		b.ResetTimer()
		for range b.N {
			for _, pos := range kids {
				_, _ = idx.PrefixString(pos)
				_ = idx.Stats(pos)
				_ = idx.TierBreakdown(pos)
			}
		}
	})

	// Cold sub-benches come in two flavours:
	//
	//	cold/...        amortizes the reopenCold cost across a
	//	                batch of `coldQueryBatch=64` ops. Reflects
	//	                bursty-related-query workloads.
	//	coldsingle/...  drops the page cache before EVERY op. Each
	//	                op pays the full first-touch latency. This
	//	                is the access pattern that distinguishes
	//	                random-hash MPHF lookups from clustered FST
	//	                walks at scale — i.e. the worst-case shape
	//	                FST Option A is supposed to fix.

	b.Run("coldsingle/lookup", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		b.ResetTimer()
		for i := range b.N {
			b.StopTimer()
			idx = reopenCold(b, idx, dir)
			b.StartTimer()
			_, _ = idx.Lookup(queries[i%len(queries)])
		}
	})
	b.Run("coldsingle/stats", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		b.ResetTimer()
		for i := range b.N {
			b.StopTimer()
			idx = reopenCold(b, idx, dir)
			b.StartTimer()
			_, _ = idx.StatsForPrefix(queries[i%len(queries)])
		}
	})

	// Cold sub-benches. Each evicts the index dir from page cache
	// before a batch of `coldQueryBatch` ops and times the batch.
	// Amortizes the reopenCold cost — at coldQueryBatch=64 the
	// reported ns/op is a fair per-call cold latency.
	//
	// DescendantsAtDepth is included separately from browse because
	// it isolates the child-range walk through core_stats.
	b.Run("cold/lookup", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		b.ResetTimer()
		for i := 0; i < b.N; i += coldQueryBatch {
			b.StopTimer()
			idx = reopenCold(b, idx, dir)
			b.StartTimer()
			batch := min(coldQueryBatch, b.N-i)
			for j := range batch {
				_, _ = idx.Lookup(queries[(i+j)%len(queries)])
			}
		}
	})
	b.Run("cold/stats", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		b.ResetTimer()
		for i := 0; i < b.N; i += coldQueryBatch {
			b.StopTimer()
			idx = reopenCold(b, idx, dir)
			b.StartTimer()
			batch := min(coldQueryBatch, b.N-i)
			for j := range batch {
				_, _ = idx.StatsForPrefix(queries[(i+j)%len(queries)])
			}
		}
	})
	b.Run("cold/prefix", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		if len(positions) == 0 {
			b.Skip("no positions")
		}
		b.ResetTimer()
		for i := 0; i < b.N; i += coldQueryBatch {
			b.StopTimer()
			idx = reopenCold(b, idx, dir)
			b.StartTimer()
			batch := min(coldQueryBatch, b.N-i)
			for j := range batch {
				_, _ = idx.PrefixString(positions[(i+j)%len(positions)])
			}
		}
	})
	b.Run("cold/tierbd", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		if len(positions) == 0 {
			b.Skip("no positions")
		}
		b.ResetTimer()
		for i := 0; i < b.N; i += coldQueryBatch {
			b.StopTimer()
			idx = reopenCold(b, idx, dir)
			b.StartTimer()
			batch := min(coldQueryBatch, b.N-i)
			for j := range batch {
				_ = idx.TierBreakdown(positions[(i+j)%len(positions)])
			}
		}
	})
	b.Run("cold/descendants", func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		if len(positions) == 0 {
			b.Skip("no positions")
		}
		b.ResetTimer()
		for i := 0; i < b.N; i += coldQueryBatch {
			b.StopTimer()
			idx = reopenCold(b, idx, dir)
			b.StartTimer()
			batch := min(coldQueryBatch, b.N-i)
			for j := range batch {
				_, _ = idx.DescendantsAtDepth(positions[(i+j)%len(positions)], 1)
			}
		}
	})
	b.Run(fmt.Sprintf("cold/browse/kids=%d", len(kids)), func(b *testing.B) {
		reportFileMetrics(b, files, nPx)
		if len(kids) == 0 {
			b.Skip("no children")
		}
		b.ResetTimer()
		for range b.N {
			b.StopTimer()
			idx = reopenCold(b, idx, dir)
			b.StartTimer()
			for _, pos := range kids {
				_, _ = idx.PrefixString(pos)
				_ = idx.Stats(pos)
				_ = idx.TierBreakdown(pos)
			}
		}
	})
}

func pickLargestDepthOneSubtreeCapped(idx *indexread.Index, candidates []string, maxScan int) []uint64 {
	var best []uint64
	scanned := 0
	for _, p := range candidates {
		if scanned >= maxScan {
			break
		}
		scanned++
		pos, ok := idx.Lookup(p)
		if !ok {
			continue
		}
		kids, err := idx.DescendantsAtDepth(pos, 1)
		if err == nil && len(kids) > len(best) {
			best = kids
		}
	}
	if root, err := idx.DescendantsAtDepth(0, 1); err == nil && len(root) > len(best) {
		best = root
	}
	return best
}

// buildGridIndex constructs an index for spec, honouring the same env
// toggles the legacy bench helpers use.
func buildGridIndex(tb testing.TB, spec benchutil.GridSpec) string {
	tb.Helper()
	dir := tb.TempDir()

	agg := extsort.NewAggregator(spec.N, 0)
	gen := benchutil.NewGridGenerator(spec)
	gen.Stream(spec.N, func(o benchutil.FakeObject) {
		agg.AddObject(o.Key, o.Size, o.TierID)
	})
	rows := agg.Drain()
	extsort.SortPrefixRows(rows)

	builder, err := extsort.NewIndexBuilder(dir, "")
	if err != nil {
		tb.Fatalf("NewIndexBuilder: %v", err)
	}
	if err := builder.SetPresentTiers(agg.PresentTiers()); err != nil {
		tb.Fatalf("SetPresentTiers: %v", err)
	}
	for _, r := range rows {
		if err := builder.Add(r); err != nil {
			tb.Fatalf("Add: %v", err)
		}
	}
	if err := builder.Finalize(); err != nil {
		tb.Fatalf("Finalize: %v", err)
	}

	return dir
}

func walkDirSizes(tb testing.TB, dir string) map[string]int64 {
	tb.Helper()
	out := map[string]int64{}
	if err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		i, _ := d.Info()
		rel, _ := filepath.Rel(dir, p)
		out[rel] = i.Size()
		return nil
	}); err != nil {
		tb.Fatalf("walk: %v", err)
	}
	return out
}

func readPrefixCount(tb testing.TB, dir string, files map[string]int64) uint64 {
	tb.Helper()
	// core_stats.bin is the most reliable count source; fall back to
	// any other header-bearing file.
	for _, name := range []string{"core_stats.bin", format.MPHFSlotsFile} {
		if _, ok := files[name]; !ok {
			continue
		}
		if n := readHeaderCount(filepath.Join(dir, name)); n > 0 {
			return n
		}
	}
	return 0
}

func reportFileMetrics(b *testing.B, files map[string]int64, nPx uint64) {
	b.Helper()
	if nPx == 0 {
		return
	}
	var total int64
	for _, sz := range files {
		total += sz
	}
	b.ReportMetric(float64(nPx), "n_prefixes")
	b.ReportMetric(float64(total)/float64(nPx), "Bpp_total")

	// Bpp_tier is the aggregate cost of tier_stats/ regardless of
	// dense vs sparse layout — sums whichever tier files actually
	// exist so the metric is comparable across runs that pick
	// different formats.
	var tierBytes int64
	for name, sz := range files {
		if filepath.Dir(name) == "tier_stats" {
			tierBytes += sz
		}
	}
	b.ReportMetric(float64(tierBytes)/float64(nPx), "Bpp_tier")

	for _, e := range gridReportedFiles {
		sz, ok := files[e.name]
		if ok {
			b.ReportMetric(float64(sz)/float64(nPx), e.metric)
		} else if e.required {
			// Surface absent files as 0 so benchstat doesn't drop the column.
			b.ReportMetric(0, e.metric)
		}
	}
}

type gridFile struct {
	name     string
	metric   string
	required bool
}

var gridReportedFiles = []gridFile{
	{"tier_stats/tier_dense.bin", "Bpp_tier_dense", false},
	{"tier_stats/tier_multi.bin", "Bpp_tier_multi", false},
	{"tier_stats/tier_multi.rows", "Bpp_tier_multi_rows", false},
	{"tier_stats/tier_multi.off.u64", "Bpp_tier_multi_off", false},
	{"tier_stats/tier_old.bin", "Bpp_tier_old", false},
	{"tier_stats/tier_old.rows", "Bpp_tier_old_rows", false},
	{"core_stats.bin", "Bpp_core", true},
	{format.CorePatchFile, "Bpp_core_patch", false},
	{format.CorePatchRowsFile, "Bpp_core_patch_rows", false},
	{format.MPHFSlotsFile, "Bpp_fpp", true},
	{"prefix_tree.bin", "Bpp_prefix_tree", false},
	{format.DepthOffsetsFile, "Bpp_depth_offsets", false},
	{format.DepthBlocksFile, "Bpp_depth_blocks", false},
}

//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func pickGridQueries(b *testing.B, idx *indexread.Index, nPx uint64, qmax int) ([]string, []uint64) {
	b.Helper()
	if nPx == 0 {
		return nil, nil
	}
	limit := min(int(nPx), qmax)
	const gridQuerySeed = 7
	rng := rand.New(rand.NewSource(gridQuerySeed))
	queries := make([]string, 0, limit)
	positions := make([]uint64, 0, limit)
	seen := map[uint64]struct{}{}
	for len(queries) < limit {
		p := uint64(rng.Intn(int(nPx)))
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		s, err := idx.PrefixString(p)
		if err != nil || s == "" {
			continue
		}
		queries = append(queries, s)
		positions = append(positions, p)
	}

	return queries, positions
}

func envInt(name string, def int) int {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	var n int
	if _, err := fmt.Sscanf(v, "%d", &n); err != nil || n <= 0 {
		return def
	}
	return n
}

func filterStr(all []string, csv string) []string {
	if csv == "" {
		return all
	}
	want := splitCSV(csv)
	out := make([]string, 0, len(want))
	for _, w := range want {
		for _, a := range all {
			if a == w {
				out = append(out, a)
				break
			}
		}
	}
	return out
}

func filterTier(all []benchutil.TierDistribution, csv string) []benchutil.TierDistribution {
	if csv == "" {
		return all
	}
	want := splitCSV(csv)
	out := make([]benchutil.TierDistribution, 0, len(want))
	for _, w := range want {
		for _, a := range all {
			if a.Name == w {
				out = append(out, a)
				break
			}
		}
	}
	return out
}

func filterSize(all []benchutil.SizeDistribution, csv string) []benchutil.SizeDistribution {
	if csv == "" {
		return all
	}
	want := splitCSV(csv)
	out := make([]benchutil.SizeDistribution, 0, len(want))
	for _, w := range want {
		for _, a := range all {
			if a.Name == w {
				out = append(out, a)
				break
			}
		}
	}
	return out
}

func splitCSV(s string) []string {
	var out []string
	cur := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == ',' {
			if v := s[cur:i]; v != "" {
				out = append(out, v)
			}
			cur = i + 1
		}
	}
	return out
}
