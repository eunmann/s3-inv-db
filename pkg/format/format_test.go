package format_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/format"
)

func TestHeaderRoundTrip(t *testing.T) {
	h := format.Header{
		Magic:   format.MagicNumber,
		Version: format.Version,
		Count:   12345,
		Width:   8,
	}

	encoded := format.EncodeHeader(h)
	if len(encoded) != format.HeaderSize {
		t.Fatalf("encoded size = %d, want %d", len(encoded), format.HeaderSize)
	}

	decoded, err := format.DecodeHeader(encoded)
	if err != nil {
		t.Fatalf("format.DecodeHeader failed: %v", err)
	}

	if decoded.Magic != h.Magic {
		t.Errorf("Magic = %x, want %x", decoded.Magic, h.Magic)
	}
	if decoded.Version != h.Version {
		t.Errorf("format.Version = %d, want %d", decoded.Version, h.Version)
	}
	if decoded.Count != h.Count {
		t.Errorf("Count = %d, want %d", decoded.Count, h.Count)
	}
	if decoded.Width != h.Width {
		t.Errorf("Width = %d, want %d", decoded.Width, h.Width)
	}
}

func TestDecodeHeaderTooShort(t *testing.T) {
	_, err := format.DecodeHeader(make([]byte, format.HeaderSize-1))
	if !errors.Is(err, format.ErrInvalidHeader) {
		t.Errorf("format.DecodeHeader(short) = %v, want format.ErrInvalidHeader", err)
	}
}

func TestArrayWriterU64(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.u64")

	w, err := format.NewArrayWriter(path, 8, nil)
	if err != nil {
		t.Fatalf("format.NewArrayWriter failed: %v", err)
	}

	values := []uint64{100, 200, 300, 400, 500}
	for _, v := range values {
		if err := w.WriteU64(v); err != nil {
			t.Fatalf("WriteU64 failed: %v", err)
		}
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Read back
	r, err := format.OpenArray(path)
	if err != nil {
		t.Fatalf("format.OpenArray failed: %v", err)
	}
	defer r.Close()

	if r.Count() != uint64(len(values)) {
		t.Errorf("Count = %d, want %d", r.Count(), len(values))
	}

	for i, expected := range values {
		val, err := r.GetU64(uint64(i))
		if err != nil {
			t.Errorf("GetU64(%d) failed: %v", i, err)
		}
		if val != expected {
			t.Errorf("GetU64(%d) = %d, want %d", i, val, expected)
		}
	}
}

func TestArrayReaderBoundsCheck(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.u64")

	w, err := format.NewArrayWriter(path, 8, nil)
	if err != nil {
		t.Fatalf("format.NewArrayWriter failed: %v", err)
	}
	_ = w.WriteU64(100)
	_ = w.WriteU64(200)
	_ = w.Close()

	r, err := format.OpenArray(path)
	if err != nil {
		t.Fatalf("format.OpenArray failed: %v", err)
	}
	defer r.Close()

	_, err = r.GetU64(2)
	if !errors.Is(err, format.ErrBoundsCheck) {
		t.Errorf("GetU64(out of bounds) = %v, want format.ErrBoundsCheck", err)
	}
}

func TestArrayWidthMismatch(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.u32")

	w, err := format.NewArrayWriter(path, 4, nil)
	if err != nil {
		t.Fatalf("format.NewArrayWriter failed: %v", err)
	}

	err = w.WriteU64(100)
	if err == nil {
		t.Error("expected width mismatch error")
	}
	_ = w.Close()
}

func TestBlobWriterReader(t *testing.T) {
	dir := t.TempDir()
	blobPath := filepath.Join(dir, "prefix_blob.bin")
	offsetsPath := filepath.Join(dir, "prefix_offsets.u64")

	w, err := format.NewBlobWriter(blobPath, offsetsPath, nil)
	if err != nil {
		t.Fatalf("format.NewBlobWriter failed: %v", err)
	}

	strings := []string{"", "a/", "a/b/", "b/", "nihongo/"}
	for _, s := range strings {
		if err := w.WriteString(s); err != nil {
			t.Fatalf("WriteString failed: %v", err)
		}
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	r, err := format.OpenBlob(blobPath, offsetsPath)
	if err != nil {
		t.Fatalf("format.OpenBlob failed: %v", err)
	}
	defer r.Close()

	if r.Count() != uint64(len(strings)) {
		t.Errorf("Count = %d, want %d", r.Count(), len(strings))
	}

	for i, expected := range strings {
		s, err := r.Get(uint64(i))
		if err != nil {
			t.Errorf("Get(%d) failed: %v", i, err)
		}
		if s != expected {
			t.Errorf("Get(%d) = %q, want %q", i, s, expected)
		}
	}
}

func TestBlobReaderBoundsCheck(t *testing.T) {
	dir := t.TempDir()
	blobPath := filepath.Join(dir, "prefix_blob.bin")
	offsetsPath := filepath.Join(dir, "prefix_offsets.u64")

	w, err := format.NewBlobWriter(blobPath, offsetsPath, nil)
	if err != nil {
		t.Fatalf("format.NewBlobWriter failed: %v", err)
	}
	_ = w.WriteString("test")
	_ = w.Close()

	r, err := format.OpenBlob(blobPath, offsetsPath)
	if err != nil {
		t.Fatalf("format.OpenBlob failed: %v", err)
	}
	defer r.Close()

	_, err = r.Get(1)
	if !errors.Is(err, format.ErrBoundsCheck) {
		t.Errorf("Get(out of bounds) = %v, want format.ErrBoundsCheck", err)
	}
}

func TestOpenArrayBadMagic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.bin")

	// Write file with wrong magic
	header := format.EncodeHeader(format.Header{
		Magic:   0xDEADBEEF,
		Version: format.Version,
		Count:   0,
		Width:   8,
	})
	if err := os.WriteFile(path, header, 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	_, err := format.OpenArray(path)
	if !errors.Is(err, format.ErrMagicMismatch) {
		t.Errorf("format.OpenArray(bad magic) = %v, want format.ErrMagicMismatch", err)
	}
}

func TestOpenArrayBadVersion(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.bin")

	header := format.EncodeHeader(format.Header{
		Magic:   format.MagicNumber,
		Version: 999,
		Count:   0,
		Width:   8,
	})
	if err := os.WriteFile(path, header, 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	_, err := format.OpenArray(path)
	if !errors.Is(err, format.ErrVersionMismatch) {
		t.Errorf("format.OpenArray(bad version) = %v, want format.ErrVersionMismatch", err)
	}
}

func TestOpenArrayFileTooSmall(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "small.bin")

	// Write header claiming 10 elements but file is too small
	header := format.EncodeHeader(format.Header{
		Magic:   format.MagicNumber,
		Version: format.Version,
		Count:   10,
		Width:   8,
	})
	if err := os.WriteFile(path, header, 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	_, err := format.OpenArray(path)
	if err == nil {
		t.Error("expected error for file too small")
	}
}

// TestOpenArrayRefusesCutTail: reading the last element loads the pad
// after it, so a file cut anywhere in it must not open.
func TestOpenArrayRefusesCutTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cut.bin")
	const count, width, pad = 3, 2, 8
	header := format.EncodeHeader(format.Header{Magic: format.MagicNumber, Version: format.Version, Count: count, Width: width})
	for cut := range pad + 1 {
		if err := os.WriteFile(path, append(header, make([]byte, count*width+pad-cut)...), 0o600); err != nil {
			t.Fatal(err)
		}
		r, err := format.OpenArray(path)
		if cut == 0 {
			if err != nil {
				t.Fatal(err)
			}
			r.Close()

			continue
		}
		if !errors.Is(err, format.ErrFileTooSmall) {
			t.Errorf("%d bytes short: OpenArray = %v, want ErrFileTooSmall", cut, err)
		}
	}
}

func TestMmapEmptyFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "empty.bin")

	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	m, err := format.OpenMmap(path)
	if err != nil {
		t.Fatalf("format.OpenMmap failed: %v", err)
	}
	defer m.Close()

	if m.Size() != 0 {
		t.Errorf("Size = %d, want 0", m.Size())
	}
	if m.Data() != nil {
		t.Errorf("Data should be nil for empty file")
	}
}

func TestArrayUnsafeGet(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.u64")

	w, err := format.NewArrayWriter(path, 8, nil)
	if err != nil {
		t.Fatalf("format.NewArrayWriter failed: %v", err)
	}
	_ = w.WriteU64(111)
	_ = w.WriteU64(222)
	_ = w.WriteU64(333)
	_ = w.Close()

	r, err := format.OpenArray(path)
	if err != nil {
		t.Fatalf("format.OpenArray failed: %v", err)
	}
	defer r.Close()

	if r.UnsafeGetU64(0) != 111 {
		t.Errorf("UnsafeGetU64(0) = %d, want 111", r.UnsafeGetU64(0))
	}
	if r.UnsafeGetU64(1) != 222 {
		t.Errorf("UnsafeGetU64(1) = %d, want 222", r.UnsafeGetU64(1))
	}
	if r.UnsafeGetU64(2) != 333 {
		t.Errorf("UnsafeGetU64(2) = %d, want 333", r.UnsafeGetU64(2))
	}
}

func TestLargeArray(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "large.u64")

	n := 10000
	w, err := format.NewArrayWriter(path, 8, nil)
	if err != nil {
		t.Fatalf("format.NewArrayWriter failed: %v", err)
	}

	for i := range n {
		if err := w.WriteU64(uint64(i * 100)); err != nil {
			t.Fatalf("WriteU64 failed: %v", err)
		}
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	r, err := format.OpenArray(path)
	if err != nil {
		t.Fatalf("format.OpenArray failed: %v", err)
	}
	defer r.Close()

	if r.Count() != uint64(n) {
		t.Errorf("Count = %d, want %d", r.Count(), n)
	}

	// Spot check
	for _, i := range []int{0, 100, 5000, 9999} {
		val, err := r.GetU64(uint64(i))
		if err != nil {
			t.Errorf("GetU64(%d) failed: %v", i, err)
		}
		expected := uint64(i * 100)
		if val != expected {
			t.Errorf("GetU64(%d) = %d, want %d", i, val, expected)
		}
	}
}
