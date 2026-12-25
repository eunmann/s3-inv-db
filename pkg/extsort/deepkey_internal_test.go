package extsort

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/extsort/events"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// deepKeyRows are the rows of one object whose key is depth slashes.
func deepKeyRows(depth int) []*PrefixRow {
	agg := NewAggregator(depth+1, 0)
	agg.AddObject(strings.Repeat("/", depth), 1, tiers.Standard)
	rows := agg.Drain()
	SortPrefixRows(rows)

	return rows
}

// buildDeepKey builds deepKeyRows(depth) on workers goroutines, calling
// probe once the rows are spooled and at each step of the finalize.
func buildDeepKey(t *testing.T, depth, workers int, probe func()) string {
	t.Helper()
	rows := deepKeyRows(depth)
	dir := filepath.Join(t.TempDir(), "index")
	b, err := NewIndexBuilder(dir, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b.replayWorkers = workers
	if workers > 1 {
		b.spool.markEvery = 64
	}
	b.SetProgress(func(events.Progress) { probe() })
	for _, row := range rows {
		if err := b.Add(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.spool.stop(); err != nil {
		t.Fatal(err)
	}
	probe()
	if err := b.Finalize(); err != nil {
		t.Fatal(err)
	}

	return dir
}

// TestDeepKeyMemoryBounded: the longest key S3 allows, all slashes, costs
// a build no more than a fixed amount over a shallow one.
func TestDeepKeyMemoryBounded(t *testing.T) {
	for name, workers := range map[string]int{"sequential": 1, "parallel": 2} {
		t.Run(name, func(t *testing.T) {
			allocated := func(depth int) uint64 {
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				buildDeepKey(t, depth, workers, func() {})
				runtime.ReadMemStats(&after)

				return after.TotalAlloc - before.TotalAlloc
			}
			shallow, deep := allocated(5), allocated(maxPrefixDepth)
			t.Logf("5 levels allocated %d MiB, %d levels %d MiB", shallow>>20, maxPrefixDepth, deep>>20)
			if deep > shallow+32<<20 {
				t.Errorf("%d levels allocated %d MiB, 5 levels %d MiB: want at most 32 MiB more", maxPrefixDepth, deep>>20, shallow>>20)
			}
		})
	}
}

// TestDeepKeyAnswers: every level of the deepest key is in the index.
func TestDeepKeyAnswers(t *testing.T) {
	for _, workers := range []int{1, 2} {
		idx, err := indexread.Open(buildDeepKey(t, maxPrefixDepth, workers, func() {}))
		if err != nil {
			t.Fatal(err)
		}
		for _, depth := range []int{0, 1, bigSpoolDepths - 1, bigSpoolDepths, bigSpoolDepths + 1, maxPrefixDepth} {
			pos, ok := idx.Lookup(strings.Repeat("/", depth))
			if !ok || idx.Stats(pos).ObjectCount != 1 || idx.Stats(pos).TotalBytes != 1 {
				t.Errorf("workers=%d depth %d: found %v, want 1 object of 1 byte", workers, depth, ok)
			}
		}
		if err := idx.Close(); err != nil {
			t.Error(err)
		}
	}
}

// TestTooDeepPrefixFailsTheBuild: a prefix no S3 key can have is refused.
func TestTooDeepPrefixFailsTheBuild(t *testing.T) {
	b, err := NewIndexBuilder(filepath.Join(t.TempDir(), "index"), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer b.cleanup()
	for _, row := range deepKeyRows(maxPrefixDepth + 1) {
		err = b.Add(row)
	}
	if !errors.Is(err, ErrTooDeep) {
		t.Errorf("Add at depth %d = %v, want ErrTooDeep", maxPrefixDepth+1, err)
	}
}

// openFiles counts this process's file descriptors; Linux only.
func openFiles(t *testing.T) int {
	t.Helper()
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil && runtime.GOOS == "linux" {
		t.Fatal(err)
	}

	return len(fds)
}

// TestDeepKeyOpenFilesBounded: open files don't grow with depth past
// bigSpoolDepths, while spooling or in the replay.
func TestDeepKeyOpenFilesBounded(t *testing.T) {
	for _, workers := range []int{1, 2} {
		before, most := openFiles(t), 0
		buildDeepKey(t, maxPrefixDepth, workers, func() { most = max(most, openFiles(t)) })
		if limit := before + bigSpoolDepths + 64; most > limit {
			t.Errorf("workers=%d: %d files open, want at most %d", workers, most, limit)
		}
	}
}
