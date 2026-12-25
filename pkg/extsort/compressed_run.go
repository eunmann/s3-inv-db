package extsort

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// Run file format: a header, then the blocks columnrun.go describes.
//
//	Magic    4 bytes (0x45585453 = "EXTS")
//	Version  4 bytes
//	Count    8 bytes, the rows
//	CRC      4 bytes, CRC-32C of the above
const (
	runFileMagic             = 0x45585453 // "EXTS"
	compressedRunFileVersion = 5
	compressedRunFileHeader  = 20
)

// CompressedRunWriter writes sorted PrefixRows to a compressed run file.
type CompressedRunWriter struct {
	file   *os.File
	blocks *columnEncoder
	enc    runEncoder
	closed bool
}

// runEncoder front-codes rows, each against the one before, into sink: a
// run file's blocks or a memory run's records.
type runEncoder struct {
	sink rowSink
	// prev is the last prefix written, "" after a row coded by its
	// caller; it is the caller's string, so nothing may write to it.
	prev  string
	count uint64
}

// rowSink takes row, whose prefix is the previous row's first shared
// bytes followed by suffix; row.Prefix is not to be read.
type rowSink interface {
	add(shared int, suffix string, row *PrefixRow) error
}

// write writes row, front-coded against the previous one.
func (e *runEncoder) write(row *PrefixRow) error {
	shared := sharedPrefixLen(e.prev, row.Prefix)
	e.prev = row.Prefix
	e.count++

	return e.sink.add(shared, row.Prefix[shared:], row)
}

// writeEncoded writes row, whose prefix is the previous row's first
// shared bytes followed by suffix, for a caller that codes it against
// less than all it shares; row.Prefix is not read. A later write
// front-codes against no prefix, which reads back the same.
func (e *runEncoder) writeEncoded(shared int, suffix string, row *PrefixRow) error {
	e.prev = ""
	e.count++

	return e.sink.add(shared, suffix, row)
}

// NewCompressedRunWriter creates a new compressed run file writer.
func NewCompressedRunWriter(path string) (*CompressedRunWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create compressed run file: %w", err)
	}
	// Close writes the header over this one.
	if _, err := f.Write(make([]byte, compressedRunFileHeader)); err != nil {
		return nil, errors.Join(fmt.Errorf("write header: %w", err), f.Close(), os.Remove(path))
	}
	blocks, err := acquireColumnEncoder(f)
	if err != nil {
		return nil, errors.Join(err, f.Close(), os.Remove(path))
	}

	return &CompressedRunWriter{file: f, blocks: blocks, enc: runEncoder{sink: blocks}}, nil
}

// Write writes a single PrefixRow to the compressed run file.
func (w *CompressedRunWriter) Write(row *PrefixRow) error {
	return w.enc.write(row)
}

// WriteAll writes a slice of PrefixRows to the compressed run file.
func (w *CompressedRunWriter) WriteAll(rows []*PrefixRow) error {
	for _, row := range rows {
		if err := w.Write(row); err != nil {
			return err
		}
	}

	return nil
}

// WriteSorted sorts the rows by prefix and writes them to the compressed run file.
func (w *CompressedRunWriter) WriteSorted(rows []*PrefixRow) error {
	SortPrefixRows(rows)

	return w.WriteAll(rows)
}

// Close writes the last blocks and the header, and closes the file.
// Idempotent: a second call returns nil even if the first failed.
func (w *CompressedRunWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true

	err := w.blocks.close()
	releaseColumnEncoder(w.blocks)
	w.blocks, w.enc.sink = nil, nil
	if err != nil {
		return errors.Join(err, w.closeFile())
	}
	var header [compressedRunFileHeader]byte
	binary.LittleEndian.PutUint32(header[0:], runFileMagic)
	binary.LittleEndian.PutUint32(header[4:], compressedRunFileVersion)
	binary.LittleEndian.PutUint64(header[8:], w.enc.count)
	binary.LittleEndian.PutUint32(header[16:], crc32.Checksum(header[:16], scratchCRC))
	if _, err := w.file.WriteAt(header[:], 0); err != nil {
		return errors.Join(fmt.Errorf("write header: %w", err), w.closeFile())
	}

	// No fsync: a run is scratch for this build only, and a crash
	// abandons the build, so durability would buy nothing.
	return w.closeFile()
}

// closeFile closes the backing file exactly once; nils the pointer so
// repeat calls are no-ops.
func (w *CompressedRunWriter) closeFile() error {
	if w.file == nil {
		return nil
	}
	f := w.file
	w.file = nil
	if err := f.Close(); err != nil {
		return fmt.Errorf("file close: %w", err)
	}

	return nil
}

// CompressedRunReader reads PrefixRows from a compressed run file.
type CompressedRunReader struct {
	file    *os.File
	records columnDecoder
	path    string
	count   uint64
	read    uint64
	ended   bool
	closed  bool
}

// OpenCompressedRunFile opens a run file for reading.
func OpenCompressedRunFile(path string) (*CompressedRunReader, error) {
	comp, err := columnDecompressor()
	if err != nil {
		return nil, fmt.Errorf("new zstd decoder: %w", err)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open compressed run file: %w", err)
	}
	var header [compressedRunFileHeader]byte
	if _, err := io.ReadFull(f, header[:]); err != nil {
		return nil, errors.Join(fmt.Errorf("read header: %w", noEOF(err)), f.Close())
	}
	switch magic, version := binary.LittleEndian.Uint32(header[0:]), binary.LittleEndian.Uint32(header[4:]); {
	case magic != runFileMagic:
		err = fmt.Errorf("%w: got %x, want %x", ErrInvalidMagic, magic, runFileMagic)
	case version != compressedRunFileVersion:
		err = fmt.Errorf("%w: %d (want %d)", ErrUnsupportedVersion, version, compressedRunFileVersion)
	case crc32.Checksum(header[:16], scratchCRC) != binary.LittleEndian.Uint32(header[16:]):
		err = fmt.Errorf("%w: the header's checksum differs", errRunRecordCorrupt)
	}
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}

	return &CompressedRunReader{
		file:    f,
		records: columnDecoder{r: f, comp: comp},
		count:   binary.LittleEndian.Uint64(header[8:]),
		path:    path,
	}, nil
}

// ReadInto reads the next row into the caller-owned PrefixRow. A file
// that ends before or after the header's count is corrupt.
func (r *CompressedRunReader) ReadInto(into *PrefixRow) error {
	_, err := r.readNext(into)

	return err
}

// readNext is ReadInto that also returns how many bytes of the previous
// row's prefix the row's prefix was coded as starting with.
func (r *CompressedRunReader) readNext(into *PrefixRow) (int, error) {
	if r.ended {
		return 0, io.EOF
	}
	shared, err := r.records.next(into)
	switch {
	case errors.Is(err, io.EOF) && r.read != r.count:
		return 0, fmt.Errorf("%w: run ends after %d of %d records", errRunRecordCorrupt, r.read, r.count)
	case err != nil:
		r.ended = errors.Is(err, io.EOF)

		return 0, err
	case r.read == r.count:
		return 0, fmt.Errorf("%w: run goes on after its %d records", errRunRecordCorrupt, r.count)
	}
	r.read++

	return shared, nil
}

func (r *CompressedRunReader) Count() uint64 {
	return r.count
}

func (r *CompressedRunReader) ReadCount() uint64 {
	return r.read
}

// Close closes the compressed run file.
func (r *CompressedRunReader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true

	r.records = columnDecoder{r: r.file} // frees the blocks

	if err := r.file.Close(); err != nil {
		return fmt.Errorf("close compressed run file: %w", err)
	}

	return nil
}

// Remove closes and removes the compressed run file.
func (r *CompressedRunReader) Remove() error {
	if err := r.Close(); err != nil {
		return err
	}
	if err := os.Remove(r.path); err != nil {
		return fmt.Errorf("remove compressed run file: %w", err)
	}

	return nil
}

//nolint:gochecknoglobals // intentional package-level encoder pool
var columnEncoderPool = newTypedPool(func() *columnEncoder { return nil })

// acquireColumnEncoder returns a pooled encoder, or a new one. Literals
// are always entropy coded: names that are hashes or UUIDs have no
// repeats, and zstd's fastest level stores those as they are though hex
// digits take four bits each.
func acquireColumnEncoder(w io.Writer) (*columnEncoder, error) {
	if enc := columnEncoderPool.Get(); enc != nil {
		enc.w = w

		return enc, nil
	}
	comp, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(1),
		zstd.WithWindowSize(256<<10),
		zstd.WithAllLitEntropyCompression(true),
		zstd.WithEncoderCRC(false),
	)
	if err != nil {
		return nil, fmt.Errorf("new zstd encoder: %w", err)
	}

	return &columnEncoder{w: w, comp: comp}, nil
}

func releaseColumnEncoder(c *columnEncoder) {
	c.w, c.last, c.rows, c.n = nil, rowStats{}, 0, 0
	for _, col := range c.block.cols() {
		*col = (*col)[:0]
	}
	columnEncoderPool.Put(c)
}

// columnDecompressor returns the decoder every reader shares: its state
// is per core decoding, not per open run.
//
//nolint:gochecknoglobals // see above
var columnDecompressor = sync.OnceValues(func() (*zstd.Decoder, error) {
	return zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxMemory(maxColumnBytes))
})
