package s3inventory

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/parquet-go/parquet-go"
)

var errOutsideChunks = errors.New("read outside the column chunks or out of order")

// chunkOnlyReaderAt fails a read that isn't the next bytes of a chunk.
type chunkOnlyReaderAt struct {
	r    io.ReaderAt
	next []ByteRange // each chunk's unread bytes; nil before the first
}

func (c *chunkOnlyReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if c.next != nil {
		i := slices.IndexFunc(c.next, func(b ByteRange) bool { return b.Start == off && off+int64(len(p)) <= b.End })
		if i < 0 {
			return 0, fmt.Errorf("%w: bytes %d+%d, chunks %v", errOutsideChunks, off, len(p), c.next)
		}
		c.next[i].Start += int64(len(p))
	}

	return c.r.ReadAt(p, off) //nolint:wrapcheck // io.ReaderAt callers test for an unwrapped io.EOF
}

// A pass reads the bytes of ColumnChunks, all of them, each chunk front
// to back, and no others: a reader of S3 ranges downloads only those.
func TestParquetReader_ReadsOnlyColumnChunks(t *testing.T) {
	for _, tc := range equivalenceCases() {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "inv.parquet")
			if err := tc.write(path); err != nil {
				t.Fatal(err)
			}
			f := openTestFile(t, path)
			src := &chunkOnlyReaderAt{r: f}
			r, err := NewParquetReaderFromReaderAt(src, f.size)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			chunks := r.ColumnChunks()
			if len(chunks) != len(r.rowGroups) {
				t.Fatalf("chunks of %d row groups, want %d", len(chunks), len(r.rowGroups))
			}
			src.next = slices.Concat(chunks...)
			readCloned(t, r.Next)
			for _, b := range src.next {
				if b.Start != b.End {
					t.Errorf("%d bytes up to %d not read", b.End-b.Start, b.End)
				}
			}
		})
	}
}

// The magic at the start of the file isn't read: it would be a request
// of its own. The one at the end is, and an encrypted file is refused.
func TestParquetReader_Magic(t *testing.T) {
	data := plainFile(t)
	open := func(data []byte) (*ParquetReader, error) {
		return NewParquetReaderFromReaderAt(bytes.NewReader(data), int64(len(data)))
	}

	noStart := append([]byte("XXXX"), data[4:]...)
	r, err := open(noStart)
	if err != nil {
		t.Fatalf("without the leading magic: %v", err)
	}
	defer r.Close()
	if got := len(readCloned(t, r.Next)); got == 0 {
		t.Error("read no rows")
	}

	for _, start := range []string{"PAR1", "PARE"} {
		encrypted := append([]byte(start), data[4:len(data)-4]...)
		if _, err := open(append(encrypted, "PARE"...)); !errors.Is(err, ErrEncrypted) {
			t.Errorf("starting %s with an encrypted footer: err = %v, want %v", start, err, ErrEncrypted)
		}
	}
	for name, bad := range map[string][]byte{
		"empty": nil, "short": data[:3], "magic_only": []byte("PAR1"), "no_footer_length": []byte("1234PAR"),
		"cut": data[:len(data)-1], "footer_over_file": []byte("\xff\xff\xff\x7fPAR1"),
	} {
		if _, err := open(bad); err == nil {
			t.Errorf("%s: opened", name)
		}
	}
}

// A read that fails with an error wrapping io.EOF, in a column's middle,
// is never taken for the end of the rows.
func TestParquetReader_WrappedEOFIsNotTheEnd(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inv.parquet")
	if err := parquet.WriteFile(path, plainRecords(), parquet.MaxRowsPerRowGroup(1500), parquet.Compression(&parquet.Uncompressed)); err != nil {
		t.Fatal(err)
	}
	f := openTestFile(t, path)
	for failAt := 1; failAt <= 25; failAt++ {
		src := &eofReaderAt{r: f, failAt: failAt}
		r, err := NewParquetReaderFromReaderAt(src, f.size)
		if err != nil {
			continue
		}
		if err := drain(r); err == nil && src.reads >= failAt {
			t.Errorf("read %d failed and the file read as complete", failAt)
		}
		_ = r.Close()
	}
}

// eofReaderAt fails its failAt-th read and every later one.
type eofReaderAt struct {
	r      io.ReaderAt
	failAt int
	reads  int
}

func (e *eofReaderAt) ReadAt(p []byte, off int64) (int, error) {
	e.reads++
	if e.reads >= e.failAt {
		return 0, fmt.Errorf("%w: %w", os.ErrDeadlineExceeded, io.EOF)
	}

	return e.r.ReadAt(p, off) //nolint:wrapcheck // io.ReaderAt callers test for an unwrapped io.EOF
}
