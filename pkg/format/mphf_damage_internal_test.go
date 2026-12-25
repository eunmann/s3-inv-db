package format

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
)

// spillTestKeys is a builder of 8 keys, all in bucket 1, written to its
// spill file but for the last few, still in the buffer.
func spillTestKeys(t *testing.T) *StreamingMPHFBuilder {
	t.Helper()
	b := NewStreamingMPHFBuilder(t.TempDir())
	t.Cleanup(func() { b.Close() })
	r := rand.New(rand.NewPCG(1, 5))
	add := func(from, to int) {
		for i := from; i < to; i++ {
			if err := b.AddKey(1<<(64-spillBits)|r.Uint64()>>spillBits, r.Uint64(), uint64(i)); err != nil {
				t.Fatal(err)
			}
		}
	}
	add(0, 6)
	if err := b.spill.files[1].writeOut(func() string { return spillPath(b.spill.dir, 1) }); err != nil {
		t.Fatal(err)
	}
	add(6, 8)

	return b
}

// eachSpillDamage calls check with every spill file one flipped bit, one
// cut or one added or swapped record away from whole.
func eachSpillDamage(whole []byte, check func(what string, i int, data []byte)) {
	for bit := range 8 * len(whole) {
		data := bytes.Clone(whole)
		data[bit/8] ^= 1 << (bit % 8)
		check("flipped bit", bit, data)
	}
	for n := range whole {
		check("cut to bytes", n, whole[:n])
	}
	first, second := whole[:spillRecordBytes], whole[spillRecordBytes:2*spillRecordBytes]
	check("record added", 1, slices.Concat(whole, first))
	check("record twice", 2, slices.Concat(first, first, whole[2*spillRecordBytes:]))
	check("records swapped", 3, slices.Concat(second, first, whole[2*spillRecordBytes:]))
}

// refused is whether err is the build's own for a damaged spill.
func refused(err error) bool {
	return errors.Is(err, ErrMPHFLookupFailed) || errors.Is(err, ErrMPHFPosition)
}

// TestMPHFSpillDamage: a spill file damaged in any bit, cut at any byte
// or with other records fails the build.
func TestMPHFSpillDamage(t *testing.T) {
	outDir := t.TempDir()
	whole, err := os.ReadFile(spillTestKeys(t).spill.files[1].path)
	if err != nil {
		t.Fatal(err)
	}
	build := func(data []byte) error {
		b := spillTestKeys(t)
		overwrite(t, b.spill.files[1].f, data)

		return errors.Join(b.Build(outDir), b.Close())
	}
	if err := build(whole); err != nil {
		t.Fatalf("undamaged: %v", err)
	}
	eachSpillDamage(whole, func(what string, i int, data []byte) {
		if err := build(data); !refused(err) {
			t.Errorf("%s %d: build = %v", what, i, err)
		}
	})
}

// TestMPHFSplitDamage: when partitions are finer than spill files, damage
// to a spill file fails its split, and damage to a partition's own file
// its read.
func TestMPHFSplitDamage(t *testing.T) {
	const partBits = spillBits + 1
	split := func(t *testing.T, bucket []byte) (*MPHFBuild, error) {
		t.Helper()
		b := spillTestKeys(t)
		if bucket != nil {
			overwrite(t, b.spill.files[1].f, bucket)
		}
		h := &MPHFBuild{b: b, plan: planPartitions(b.spill.hist, b.count, partBits, maxPartitionKeys), maxWorkers: 1}

		err := h.split()

		return h, err
	}
	b := spillTestKeys(t)
	bucket, err := os.ReadFile(b.spill.files[1].path)
	if err != nil {
		t.Fatal(err)
	}
	eachSpillDamage(bucket, func(what string, i int, data []byte) {
		if _, err := split(t, data); !refused(err) {
			t.Errorf("bucket file, %s %d: split = %v", what, i, err)
		}
	})

	h, err := split(t, nil)
	if err != nil {
		t.Fatalf("undamaged: %v", err)
	}
	part := 2 // bucket 1's partitions are 2 and 3
	if h.plan.counts[3] > h.plan.counts[2] {
		part = 3
	}
	path := partPath(h.b.spill.dir, part)
	whole, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var s partScratch
	read := func(data []byte) error {
		f, err := os.Create(path) // readPart removes it
		if err != nil {
			t.Fatal(err)
		}
		overwrite(t, f, data)
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		return h.readPart(part, &s, make([]byte, spillReadBytes))
	}
	if err := read(whole); err != nil {
		t.Fatalf("undamaged: %v", err)
	}
	eachSpillDamage(whole, func(what string, i int, data []byte) {
		if err := read(data); !refused(err) {
			t.Errorf("partition file, %s %d: read = %v", what, i, err)
		}
	})
}

// overwrite makes data f's contents.
func overwrite(t *testing.T, f *os.File, data []byte) {
	t.Helper()
	if err := f.Truncate(int64(len(data))); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
}
