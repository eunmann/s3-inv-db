package extsort

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// drainRunFile reads the run file data to its end, by ReadInto, and
// returns its rows and the error that ended it: io.EOF if clean.
func drainRunFile(t *testing.T, path string, data []byte) ([]PrefixRow, error) {
	t.Helper()
	rewriteFile(t, path, data)
	r, err := OpenCompressedRunFile(path)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var rows []PrefixRow
	for {
		var row PrefixRow
		if err := r.ReadInto(&row); err != nil {
			return rows, err
		}
		rows = append(rows, row)
	}
}

// runShapes are runs whose rows fill a block's columns in every way.
func runShapes() map[string][]PrefixRow {
	rng := rand.New(rand.NewPCG(1, 2))
	rows := func(n int, prefix func(i int) string, stats func(i int, r *PrefixRow)) []PrefixRow {
		out := make([]PrefixRow, n)
		for i := range out {
			p := prefix(i)
			out[i] = PrefixRow{Prefix: p, Depth: uint16(strings.Count(p, "/"))}
			stats(i, &out[i])
		}

		return out
	}
	one := func(_ int, r *PrefixRow) { r.AddTier(tiers.Standard, 1, rng.Uint64N(1<<40)) }

	return map[string][]PrefixRow{
		"mixed": randomSortedRows(rng, 40_000),
		"none":  nil,
		"root":  {{Prefix: "", Count: 3, TotalBytes: 9}},
		// A few bytes a row, all counts and bytes the row before's.
		"tiny": rows(100_000, func(i int) string { return fmt.Sprintf("%06d/", i) }, func(_ int, r *PrefixRow) { r.AddTier(tiers.Standard, 1, 0) }),
		// Names no column compresses.
		"hashes": rows(5000, func(i int) string { return fmt.Sprintf("%04x%016x%016x/", i, rng.Uint64(), rng.Uint64()) }, one),
		// The longest keys, a segment to a byte and in one segment.
		"deepest": rows(500, func(i int) string { return fmt.Sprintf("%04d/", i) + strings.Repeat("a/", (maxKeyBytes-5)/2) }, one),
		"longest": rows(500, func(i int) string { return fmt.Sprintf("%04d", i) + strings.Repeat("k", maxKeyBytes-5) + "/" }, one),
		"versions": rows(20_000, func(i int) string { return fmt.Sprintf("u/%05d/", i) }, func(i int, r *PrefixRow) {
			r.AddTier(tiers.Standard, uint64(1+i%3), uint64(i%5)*100)
			r.AddTier(tiers.Noncurrent(tiers.Standard), uint64(1+i%2), uint64(i%7)*100)
		}),
	}
}

// TestRunFileRoundTrip: every row reads back equal, its depth the
// slashes of its prefix, with the shared length it was coded with,
// whether a record is front-coded against all it shares or less.
func TestRunFileRoundTrip(t *testing.T) {
	for name, rows := range runShapes() {
		for _, all := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/share_all=%v", name, all), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "run.crun")
				w, err := NewCompressedRunWriter(path)
				if err != nil {
					t.Fatal(err)
				}
				rng := rand.New(rand.NewPCG(3, 4))
				shared := make([]int, len(rows))
				prev := ""
				for i := range rows {
					row := rows[i]
					shared[i] = sharedPrefixLen(prev, row.Prefix)
					if all {
						err = w.Write(&row)
					} else {
						shared[i] = rng.IntN(shared[i] + 1)
						row.Prefix, row.Depth = "unread", 0
						err = w.enc.writeEncoded(shared[i], rows[i].Prefix[shared[i]:], &row)
					}
					if err != nil {
						t.Fatal(err)
					}
					prev = rows[i].Prefix
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				r, err := OpenCompressedRunFile(path)
				if err != nil {
					t.Fatal(err)
				}
				defer r.Close()
				if r.Count() != uint64(len(rows)) {
					t.Fatalf("Count = %d, want %d", r.Count(), len(rows))
				}
				got := make([]PrefixRow, len(rows)) // read whole: no row may alias a block
				for i := range got {
					n, err := r.readNext(&got[i])
					if err != nil || n != shared[i] {
						t.Fatalf("row %d: %d bytes shared, %v; want %d", i, n, err, shared[i])
					}
					if slashes := strings.Count(got[i].Prefix, "/"); int(got[i].Depth) != slashes {
						t.Fatalf("row %d: depth %d, its prefix %q has %d slashes", i, got[i].Depth, got[i].Prefix, slashes)
					}
				}
				if diff := diffRows(rows, got); diff != "" {
					t.Fatalf("(-written +read):\n%s", diff)
				}
				for range 2 {
					if _, err := r.readNext(&PrefixRow{}); !errors.Is(err, io.EOF) {
						t.Fatalf("after the last row: %v, want EOF", err)
					}
				}
			})
		}
	}
}

// setRunCount sets data's row count and the header's checksum to match.
func setRunCount(data []byte, count uint64) {
	binary.LittleEndian.PutUint64(data[8:], count)
	binary.LittleEndian.PutUint32(data[16:], crc32.Checksum(data[:16], scratchCRC))
}

// TestRunFileDamage: a run file with any bit flipped, cut at any byte, or
// added to, never reads to a clean end; nor does one whose blocks are
// whole but hold other than the count's rows.
func TestRunFileDamage(t *testing.T) {
	rng := rand.New(rand.NewPCG(321, 1))
	rows := randomSortedRows(rng, 60)
	dir := t.TempDir()
	// Two blocks and the one that ends the file.
	runFile := func(name string, rows []PrefixRow) ([]byte, []int) {
		path := filepath.Join(dir, name)
		w, err := NewCompressedRunWriter(path)
		if err != nil {
			t.Fatal(err)
		}
		ends := []int{compressedRunFileHeader}
		for _, half := range [][]PrefixRow{rows[:len(rows)/2], rows[len(rows)/2:]} {
			for i := range half {
				if err := w.Write(&half[i]); err != nil {
					t.Fatal(err)
				}
			}
			if len(half) > 0 {
				if err := w.blocks.flush(); err != nil {
					t.Fatal(err)
				}
				ends = append(ends, ends[len(ends)-1]+len(w.blocks.out))
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}

		return data, ends
	}
	whole, ends := runFile("whole.crun", rows)
	path := filepath.Join(dir, "damaged.crun")
	if got, err := drainRunFile(t, path, whole); !errors.Is(err, io.EOF) || !slices.EqualFunc(got, rows, sameRow) {
		t.Fatalf("undamaged: %d of %d rows, then %v", len(got), len(rows), err)
	}
	check := func(what string, i int, data []byte) {
		t.Helper()
		got, err := drainRunFile(t, path, data)
		if !errors.Is(err, errRunRecordCorrupt) && !errors.Is(err, ErrInvalidMagic) && !errors.Is(err, ErrUnsupportedVersion) {
			t.Errorf("%s %d: %d rows of %d, then %v", what, i, len(got), len(rows), err)
		}
	}

	for bit := range 8 * len(whole) {
		data := bytes.Clone(whole)
		data[bit/8] ^= 1 << (bit % 8)
		check("flipped bit", bit, data)
	}
	for n := range whole {
		check("cut to bytes", n, whole[:n])
	}
	for count := range 2 * len(rows) {
		if count == len(rows) {
			continue
		}
		data := bytes.Clone(whole)
		setRunCount(data, uint64(count))
		check("count set to", count, data)
	}
	// Fewer rows, whole to their own end, under this run's header.
	for _, n := range []int{0, 1, len(rows) - 1} {
		fewer, _ := runFile("fewer.crun", rows[:n])
		check("cut to rows", n, append(bytes.Clone(whole[:compressedRunFileHeader]), fewer[compressedRunFileHeader:]...))
	}
	first, second, last := whole[ends[0]:ends[1]], whole[ends[1]:ends[2]], whole[ends[2]:]
	head := whole[:compressedRunFileHeader]
	for i, blocks := range [][][]byte{
		{head, second, last},               // a block lost
		{head, first, last},                // the other
		{head, first, first, second, last}, // one twice
		{head, second, first, last},        // out of order
		{whole, last},                      // ended twice
		{whole, first, second, last},       // a run after it
		{whole, {0}},                       // a byte after it
	} {
		check("blocks rearranged", i, slices.Concat(blocks...))
	}
}

// TestRunFileDamageFailsMerge: every reader of run files, the final
// merge's read-ahead, a disk round and the single-run build, fails on a
// count damaged either way.
func TestRunFileDamageFailsMerge(t *testing.T) {
	runs := aheadTestRuns(3, 50)
	n := len(runs[1])
	for _, m := range mergeDrains {
		t.Run(m.name, func(t *testing.T) {
			for _, count := range []int{0, 1, n - 1, n + 3} {
				sources := memSources(runs)
				sources[1] = openWithCount(t, runs[1], count)
				if _, err := m.drain(sources); !errors.Is(err, errRunRecordCorrupt) {
					t.Errorf("%d of %d rows counted: merge = %v, want errRunRecordCorrupt", count, n, err)
				}
			}
		})
	}
	t.Run("single run", func(t *testing.T) {
		for _, count := range []int{n - 1, n + 3} {
			it := &singleRunIterator{reader: openWithCount(t, runs[1], count)}
			var err error
			for err == nil {
				_, err = it.Next()
			}
			if !errors.Is(err, errRunRecordCorrupt) {
				t.Errorf("%d of %d rows counted: Next = %v, want errRunRecordCorrupt", count, n, err)
			}
		}
	})
}

// openWithCount opens a run file of rows whose header says count.
func openWithCount(t *testing.T, rows []PrefixRow, count int) *CompressedRunReader {
	t.Helper()
	path := filepath.Join(t.TempDir(), "run.crun")
	writeTestRunFile(t, path, rows, rand.New(rand.NewPCG(321, 2)))
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	header := make([]byte, compressedRunFileHeader)
	if _, err := io.ReadFull(f, header); err != nil {
		t.Fatal(err)
	}
	setRunCount(header, uint64(count))
	if _, err := f.WriteAt(header, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := OpenCompressedRunFile(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })

	return r
}

// TestOpenRunHeapBytes: the merge's memory budget covers what an open run
// reader holds, whatever its rows.
func TestOpenRunHeapBytes(t *testing.T) {
	const n = 64
	heap := func() int64 {
		runtime.GC()
		runtime.GC()
		live, _ := heapReadings()

		return int64(live)
	}
	for name, rows := range runShapes() {
		path := filepath.Join(t.TempDir(), "run.crun")
		writeTestRunFile(t, path, rows, rand.New(rand.NewPCG(5, 6)))
		before := heap()
		readers := make([]*CompressedRunReader, n)
		for i := range readers {
			r, err := OpenCompressedRunFile(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { r.Close() })
			var row PrefixRow
			for range len(rows) * 3 / 4 {
				if err := r.ReadInto(&row); err != nil {
					t.Fatal(err)
				}
			}
			readers[i] = r
		}
		held := (heap() - before) / n
		runtime.KeepAlive(readers)
		t.Logf("%s: %d bytes a reader", name, held)
		if held > openRunHeapBytes {
			t.Errorf("%s: %d bytes a reader, openRunHeapBytes is %d", name, held, openRunHeapBytes)
		}
	}
}
