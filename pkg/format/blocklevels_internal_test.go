package format

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

// TestBlocksWithBytes compares the search with every block's own rows,
// over spans of depths with zero, one and two levels above their blocks:
// it returns each block holding a row of at least the minimum, in order,
// and no whole block without one within the bounds' rounding of it.
func TestBlocksWithBytes(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 11))
	sizes := []int{1, 200, 5000, 64*64*64 + 700}
	dir := t.TempDir()
	w, err := NewDepthIndexWriter(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	var bytes []uint64
	for depth, n := range sizes {
		for range n {
			// Mostly small, now and then large, so few blocks match.
			v := rng.Uint64N(1 << 20)
			if rng.IntN(500) == 0 {
				v = rng.Uint64() >> rng.UintN(40)
			}
			bytes = append(bytes, v)
			if err := w.Add(uint32(depth), 1, v); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	d, err := OpenDepthIndex(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	for depth := range uint32(len(sizes)) {
		full := Span{Lo: d.Start(depth), Hi: d.Start(depth + 1)}
		for i := range 200 {
			span := full
			if i > 0 {
				span.Lo += rng.Uint64N(full.Len())
				span.Hi = span.Lo + 1 + rng.Uint64N(full.Hi-span.Lo)
			}
			minBytes := rng.Uint64() >> rng.UintN(64)
			t.Run(fmt.Sprintf("depth=%d/%d", depth, i), func(t *testing.T) {
				checkBlocksWithBytes(t, d, bytes, depth, span, minBytes)
			})
		}
	}
}

func checkBlocksWithBytes(t *testing.T, d *DepthIndex, bytes []uint64, depth uint32, span Span, minBytes uint64) {
	t.Helper()
	got, read := d.BlocksWithBytes(nil, depth, span, minBytes)
	blocks := d.SpanBlocks(depth, span)
	next := 0
	for i := range blocks.Len() {
		e := blocks.Entries(i)
		var most uint64
		for row := e.Lo; row < e.Hi; row++ {
			most = max(most, bytes[row])
		}
		returned := next < len(got) && got[next] == e
		if returned {
			next++
		}
		if !returned && most >= minBytes {
			t.Fatalf("span %v: block %v holds %d of at least %d, not returned", span, e, most, minBytes)
		}
		if returned && e.Len() == DepthBlockSize && most < MaxFloor(boundValue(boundCodeUp(minBytes))) {
			t.Fatalf("span %v: block %v returned for %d, its largest row is %d", span, e, minBytes, most)
		}
	}
	if next != len(got) {
		t.Fatalf("span %v: %d of %d runs returned are not its blocks, in order", span, len(got)-next, len(got))
	}
	if limit := (len(got) + 1) * maxBlockLevels * blockFanout; read > limit {
		t.Fatalf("span %v: read %d bounds for %d runs, at most %d expected", span, read, len(got), limit)
	}
}
