package extsort

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"github.com/rs/zerolog"
)

// Run file format, little-endian:
//
//	Magic:    4 bytes  (0x45585453 = "EXTS")
//	Version:  4 bytes
//	Count:    8 bytes  (records)
//	Checksum: 4 bytes  (CRC-32C of the records, then the count)
//
// then the records in sorted order, each in the varint layout
// encodeRunRecord writes (types.go). They are not compressed: zstd halved
// them, for about a tenth more CPU in a build that spills.
const (
	runFileMagic      = 0x45585453 // "EXTS"
	runFileVersion    = 5
	runCountOffset    = 8
	runChecksumOffset = 16
	runFileHeader     = 20
)

//nolint:gochecknoglobals // constant table
var runFileTable = crc32.MakeTable(crc32.Castagnoli)

// runFileSum is a run file's checksum, for count records summing to crc.
func runFileSum(crc uint32, count uint64) uint32 {
	return crc32.Update(crc, runFileTable, binary.LittleEndian.AppendUint64(nil, count))
}

// DefaultRunBufferSize is the default I/O buffer for run-file reader
// and writer instances when the caller passes 0. Big enough to
// amortise syscall overhead on sequential append/scan, small enough
// that holding several per worker stays well under any memory cap.
//
// Exported so benches and integration tests can reuse the same default
// without duplicating the literal across files.
const DefaultRunBufferSize = 4 * 1024 * 1024

// Sentinel errors for the extsort package. Wrap with %w when adding
// context via fmt.Errorf so callers can match with errors.Is.
var (
	// ErrInvalidMagic indicates a run file has the wrong magic number.
	ErrInvalidMagic = errors.New("invalid magic")
	// ErrUnsupportedVersion indicates an unsupported run file format version.
	ErrUnsupportedVersion = errors.New("unsupported run file version")
	// ErrNoInputPaths indicates a merge call received no input paths.
	ErrNoInputPaths = errors.New("no input paths provided")
)

// removeFiles best-effort deletes each path. Used on cancellation /
// failure paths in the merge pipeline where the original error is the
// one that matters and a missed cleanup is bounded to temp files.
func removeFiles(paths []string) {
	for _, p := range paths {
		_ = os.Remove(p)
	}
}

// logCleanupErr logs a cleanup failure at Warn so a missed temp-file
// delete is visible without masking the originating error.
func logCleanupErr(log *zerolog.Logger, op, path string, err error) {
	if err == nil || os.IsNotExist(err) {
		return
	}
	log.Warn().Str("op", op).Str("path", path).Err(err).Msg("cleanup failed")
}

// writeAndCloseRun writes a run's rows, sorted by prefix, through w with
// write; on a write error it closes w and deletes runPath before
// returning. On success it returns the close result so the caller can
// react to a close-only failure.
func writeAndCloseRun(w *RunWriter, runPath string, write func() error) error {
	if err := write(); err != nil {
		_ = w.Close()
		_ = os.Remove(runPath)

		return fmt.Errorf("write run: %w", err)
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("close run writer: %w", err)
	}

	return nil
}

// RunWriter writes sorted PrefixRows to a run file.
type RunWriter struct {
	file   *os.File
	path   string
	enc    runEncoder
	crc    uint32 // of the records written
	closed bool
}

// runEncoder writes rows as run records: it front-codes each against the
// previous one into buf and hands buf to sink once it holds flushAt
// bytes, so a sink only ever sees whole records. A run file's sink writes
// them; a run kept in memory keeps the buffers.
type runEncoder struct {
	sink runSink
	buf  []byte
	// prev is the last prefix written, "" after a record coded by its
	// caller; it is the caller's string, so nothing may write to it.
	prev    string
	flushAt int
	count   uint64
	size    uint64
}

// runSink takes a buffer of whole records from a runEncoder and returns
// the one to encode the next records into.
type runSink interface {
	take(full []byte) ([]byte, error)
}

// runRecordSlack is room left at the end of a runEncoder's buffer for
// the record that fills it: more than any record of a key S3 allows
// needs, so the buffer does not grow.
const runRecordSlack = 4 << 10

// newRunEncoder returns an encoder into sink through a buffer of
// bufSize bytes.
func newRunEncoder(sink runSink, bufSize int) runEncoder {
	e := runEncoder{sink: sink, buf: make([]byte, 0, bufSize)}
	e.setFlushAt()

	return e
}

// setFlushAt fills the buffer to all but runRecordSlack, or half of a
// small one.
func (e *runEncoder) setFlushAt() {
	e.flushAt = max(cap(e.buf)-runRecordSlack, cap(e.buf)/2)
}

// write writes row's record, front-coded against the previous one.
func (e *runEncoder) write(row *PrefixRow) error {
	start := len(e.buf)
	shared := sharedPrefixLen(e.prev, row.Prefix)
	e.buf = encodeRunRecordShared(e.buf, shared, row.Prefix[shared:], row)
	e.prev = row.Prefix

	return e.wrote(start)
}

// writeEncoded writes row, whose prefix is the previous record's first
// shared bytes followed by suffix, for a caller that codes it against
// less than all it shares; row.Prefix is not read. A later write
// front-codes against no prefix, which reads back the same.
func (e *runEncoder) writeEncoded(shared int, suffix string, row *PrefixRow) error {
	start := len(e.buf)
	e.buf = encodeRunRecordShared(e.buf, shared, suffix, row)
	e.prev = ""

	return e.wrote(start)
}

// wrote counts the record buf holds from start and hands buf to the sink
// once it is full.
func (e *runEncoder) wrote(start int) error {
	e.count++
	e.size += uint64(len(e.buf) - start)
	if len(e.buf) < e.flushAt {
		return nil
	}

	return e.flush()
}

// flush hands the records in buf to the sink.
func (e *runEncoder) flush() error {
	if len(e.buf) == 0 {
		return nil
	}
	buf, err := e.sink.take(e.buf)
	e.buf = buf
	e.setFlushAt()
	if err != nil {
		return fmt.Errorf("write records: %w", err)
	}

	return nil
}

// NewRunWriter creates the run file at path, written through a buffer of
// bufferSize bytes (0 for DefaultRunBufferSize).
func NewRunWriter(path string, bufferSize int) (*RunWriter, error) {
	if bufferSize <= 0 {
		bufferSize = DefaultRunBufferSize
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create run file: %w", err)
	}
	// Close writes the header, once the count and checksum are known.
	if _, err := f.Seek(runFileHeader, io.SeekStart); err != nil {
		return nil, errors.Join(fmt.Errorf("seek past header: %w", err), f.Close(), os.Remove(path))
	}
	w := &RunWriter{file: f, path: path}
	w.enc = newRunEncoder(w, bufferSize)

	return w, nil
}

// take writes a buffer of records.
func (w *RunWriter) take(full []byte) ([]byte, error) {
	w.crc = crc32.Update(w.crc, runFileTable, full)
	if _, err := w.file.Write(full); err != nil {
		return full[:0], err //nolint:wrapcheck // the encoder names the write
	}

	return full[:0], nil
}

// Write writes a single PrefixRow to the run file.
func (w *RunWriter) Write(row *PrefixRow) error {
	return w.enc.write(row)
}

// WriteAll writes a slice of PrefixRows to the run file.
func (w *RunWriter) WriteAll(rows []*PrefixRow) error {
	for _, row := range rows {
		if err := w.Write(row); err != nil {
			return err
		}
	}

	return nil
}

// WriteSorted sorts the rows by prefix and writes them to the run file.
func (w *RunWriter) WriteSorted(rows []*PrefixRow) error {
	SortPrefixRows(rows)

	return w.WriteAll(rows)
}

// Close writes the rows still buffered and the header, and closes the
// file. Idempotent: a second call returns nil even if the first call
// returned an error (the file is always closed exactly once).
func (w *RunWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true

	if err := w.enc.flush(); err != nil {
		return errors.Join(fmt.Errorf("flush buffer: %w", err), w.closeFile())
	}
	header := make([]byte, 0, runFileHeader)
	header = binary.LittleEndian.AppendUint32(header, runFileMagic)
	header = binary.LittleEndian.AppendUint32(header, runFileVersion)
	header = binary.LittleEndian.AppendUint64(header, w.enc.count)
	header = binary.LittleEndian.AppendUint32(header, runFileSum(w.crc, w.enc.count))
	if _, err := w.file.WriteAt(header, 0); err != nil {
		return errors.Join(fmt.Errorf("write header: %w", err), w.closeFile())
	}

	// No fsync: a run is scratch for this build only, and a crash
	// abandons the build, so durability would buy nothing.
	return w.closeFile()
}

// closeFile closes the backing file exactly once; nils the pointer so
// repeat calls are no-ops.
func (w *RunWriter) closeFile() error {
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

// RunReader reads PrefixRows from a run file.
type RunReader struct {
	file    *os.File
	body    *runBody
	records runRecordDecoder
	path    string
	count   uint64
	read    uint64
	want    uint32 // the header's checksum
	closed  bool
}

// runBody reads a run file's records, summing what it has read.
type runBody struct {
	f   *os.File
	crc uint32
}

func (b *runBody) Read(p []byte) (int, error) {
	n, err := b.f.Read(p)
	b.crc = crc32.Update(b.crc, runFileTable, p[:n])

	return n, err //nolint:wrapcheck // io.Reader passes io.EOF as is
}

// OpenRunFile opens a run file for reading.
func OpenRunFile(path string, bufferSize int) (*RunReader, error) {
	if bufferSize <= 0 {
		bufferSize = DefaultRunBufferSize
	}

	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open run file: %w", err)
	}

	header := make([]byte, runFileHeader)
	if _, err := io.ReadFull(f, header); err != nil {
		return nil, errors.Join(fmt.Errorf("read header: %w", err), f.Close())
	}
	if magic := binary.LittleEndian.Uint32(header[0:4]); magic != runFileMagic {
		return nil, errors.Join(fmt.Errorf("%w: got %x, want %x", ErrInvalidMagic, magic, runFileMagic), f.Close())
	}
	if version := binary.LittleEndian.Uint32(header[4:8]); version != runFileVersion {
		return nil, errors.Join(fmt.Errorf("%w: %d (want %d)", ErrUnsupportedVersion, version, runFileVersion), f.Close())
	}
	body := &runBody{f: f}

	return &RunReader{
		file:    f,
		body:    body,
		records: runRecordDecoder{in: readWindow{r: bufio.NewReaderSize(body, bufferSize)}},
		count:   binary.LittleEndian.Uint64(header[runCountOffset:]),
		want:    binary.LittleEndian.Uint32(header[runChecksumOffset:]),
		path:    path,
	}, nil
}

// ReadInto reads the next row into the caller-owned PrefixRow. A
// stream that ends before the header's count is corrupt.
func (r *RunReader) ReadInto(into *PrefixRow) error {
	_, err := r.readNext(into)

	return err
}

// readNext is ReadInto that also returns how many bytes of the previous
// row's prefix the row's prefix was coded as starting with.
func (r *RunReader) readNext(into *PrefixRow) (int, error) {
	if r.read >= r.count {
		return 0, r.end()
	}
	shared, err := r.records.next(into)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return 0, fmt.Errorf("%w: run ends after %d of %d records", errRunRecordCorrupt, r.read, r.count)
		}

		return 0, err
	}
	r.read++

	return shared, nil
}

// end checks, after the last row, that the file held the bytes written:
// io.EOF if so.
func (r *RunReader) end() error {
	if _, err := io.Copy(io.Discard, r.body); err != nil {
		return fmt.Errorf("read to the end of the run: %w", err)
	}
	if sum := runFileSum(r.body.crc, r.count); sum != r.want {
		return fmt.Errorf("%w: checksum %08x, want %08x", errRunRecordCorrupt, sum, r.want)
	}

	return io.EOF
}

func (r *RunReader) Count() uint64 {
	return r.count
}

func (r *RunReader) ReadCount() uint64 {
	return r.read
}

// Close closes the run file.
func (r *RunReader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true

	if err := r.file.Close(); err != nil {
		return fmt.Errorf("close run file: %w", err)
	}

	return nil
}

// Remove closes and removes the run file.
func (r *RunReader) Remove() error {
	if err := r.Close(); err != nil {
		return err
	}
	if err := os.Remove(r.path); err != nil {
		return fmt.Errorf("remove run file: %w", err)
	}

	return nil
}
