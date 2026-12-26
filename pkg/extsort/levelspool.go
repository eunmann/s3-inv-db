package extsort

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// levelSpool holds the build's prefixes by depth until Finalize. Rows
// arrive in key order (preorder) but the index stores them in level
// order: every depth-0 row, then every depth-1 row, each depth in key
// order. Each depth's records stream uncompressed to their own file
// through a buffer; Finalize reads the depths back, a run between
// two marks at a time on every core, and writes the index files in level
// order, removing each depth's file once read. Memory is one buffer per
// depth, whatever the prefix count, plus the hand-off batches and the
// marks. The first bigSpoolDepths depths have levelSpoolBufSize buffers
// and keep their files open; the at most maxPrefixDepth below them have
// deepSpoolBufSize ones and open their file for each flush: 16 MiB and
// bigSpoolDepths files at most.
//
// Add fills records (next, commit) in batches that three stage
// goroutines take in turn, so the builder's serial loop does only the
// tree bookkeeping and the hashing. The plan stage runs plan over a
// batch, then hands it to the keys stage and the write stage together;
// the batch is free again once both are done with it. Each stage takes
// the batches in Add order. One goroutine doing all three was the
// building phase's critical path.
//
// Every markEvery rows of a depth the write stage marks where the next
// record starts and what the rows before it take of the tier files, so
// the replay can decode and write the rows from one mark to the next on
// their own (levelChunks).
type levelSpool struct {
	err error // the stages' first error; read once they have stopped
	dir string
	// markEvery is the rows between two marks of a depth: a multiple of
	// format.DepthBlockSize, so the rows between marks fill whole depth
	// blocks.
	markEvery uint64
	// plan, when set, sees each entry before its record is written,
	// every entry once in Add order. It appends the record's tier slots
	// to slots, the batch's buffer, and returns it; its error fails the
	// spool as a write error does.
	plan func(e *spoolEntry, slots []uint64) ([]uint64, error)
	// tally, when set, counts a row with the given tier mask as
	// format.TierStatsPlan.Tally does.
	tally func(c *format.TierCounts, mask uint64)
	// keys, when set, sees each entry once plan has, while the write
	// stage may be reading it, every entry once in Add order. It must not
	// write the entry; its error fails the spool as a write error does.
	keys func(e *spoolEntry) error
	// batch is the one Add is filling; full carries batches to the plan
	// stage, planned and keyed from it to the write and keys stages, and
	// free back to Add.
	batch   *spoolBatch
	full    chan *spoolBatch
	planned chan *spoolBatch
	keyed   chan *spoolBatch
	free    chan *spoolBatch
	depths  []*spoolFile // index = depth
	stages  sync.WaitGroup
	errOnce sync.Once
	failed  atomic.Bool
	started bool
	stopped bool
}

// spoolBatchRows and spoolBatches size the hand-off to the stages: six
// batches of 1024 rows, about 1.3 MiB in all with one class a row and
// 9 MiB with every class, current and old, in each. Beside the one being
// filled and one at each stage, two are queued, so a stage that stalls
// for a moment does not stall the others.
const (
	spoolBatchRows = 1024
	spoolBatches   = 6
)

// spoolBatch is a batch of rows, their classes and the tier slots plan
// gave them.
type spoolBatch struct {
	rows    []spoolEntry
	classes []tiers.ClassStats
	tiers   []uint64
	// pending counts the stages after plan still using the batch; the
	// last to finish frees it.
	pending atomic.Int32
}

// spoolEntry is a row on its way to the spool: its record, its depth
// and what plan and keys take from it that is not spooled.
type spoolEntry struct {
	rec   spoolRecord
	depth int
	// keyHash, fp and local (the prefix's index within its depth) are
	// for keys to hand the MPHF builder.
	keyHash, fp, local uint64
	// name is the last segment, without its slash (empty for the root),
	// for the plan to intern into rec.segID.
	name []byte
	// classes is what the row holds in each class, for the plan to turn
	// into rec's tier slots.
	classes []tiers.ClassStats
}

// errSpoolStopped is returned by commit once the spool was finished.
var errSpoolStopped = errors.New("level spool already finished")

func newLevelSpool(dir string) *levelSpool {
	return &levelSpool{dir: dir, markEvery: spoolMarkRows}
}

// next returns the entry for the next row; commit hands it over once
// filled. The stages start with the first row.
func (s *levelSpool) next() *spoolEntry {
	if !s.started && !s.stopped {
		s.started = true
		s.full = make(chan *spoolBatch, spoolBatches-1)
		s.planned = make(chan *spoolBatch, spoolBatches)
		s.keyed = make(chan *spoolBatch, spoolBatches)
		s.free = make(chan *spoolBatch, spoolBatches)
		for range spoolBatches - 1 {
			s.free <- &spoolBatch{rows: make([]spoolEntry, 0, spoolBatchRows)}
		}
		s.batch = &spoolBatch{rows: make([]spoolEntry, 0, spoolBatchRows)}
		s.stages.Go(s.planStage)
		s.stages.Go(func() { s.follow(s.planned, s.write) })
		s.stages.Go(func() { s.follow(s.keyed, s.keys) })
	}
	s.batch.rows = s.batch.rows[:len(s.batch.rows)+1]

	return &s.batch.rows[len(s.batch.rows)-1]
}

// setClasses gives e, the entry next returned, row's classes.
func (s *levelSpool) setClasses(e *spoolEntry, row *PrefixRow) {
	start := len(s.batch.classes)
	s.batch.classes = row.appendClasses(s.batch.classes)
	e.classes = s.batch.classes[start:]
}

// commit hands the entry next returned to the stages, sending the
// batch once full. It returns the stages' first error once one has
// failed, a few batches after the row it failed on.
func (s *levelSpool) commit() error {
	if s.stopped {
		s.batch.rows, s.batch.classes = s.batch.rows[:0], s.batch.classes[:0]
		if s.err != nil {
			return s.err
		}

		return errSpoolStopped
	}
	if len(s.batch.rows) < cap(s.batch.rows) {
		return nil
	}
	if s.failed.Load() {
		return s.stop()
	}
	s.full <- s.batch
	s.batch = <-s.free
	s.batch.rows, s.batch.classes = s.batch.rows[:0], s.batch.classes[:0]

	return nil
}

// fail records the stages' first error and has every stage skip the
// batches after it.
func (s *levelSpool) fail(err error) {
	s.errOnce.Do(func() { s.err = err })
	s.failed.Store(true)
}

// planStage runs plan over each batch's rows in order, then hands the
// batch to the write and keys stages. After an error it only hands
// batches on.
func (s *levelSpool) planStage() {
	for b := range s.full {
		if s.plan != nil && !s.failed.Load() {
			b.tiers = b.tiers[:0]
			for i := range b.rows {
				var err error
				if b.tiers, err = s.plan(&b.rows[i], b.tiers); err != nil {
					s.fail(err)

					break
				}
			}
		}
		b.pending.Store(2)
		s.planned <- b
		s.keyed <- b
	}
	close(s.planned)
	close(s.keyed)
}

// follow is a stage after plan: it runs fn over each batch's rows in
// order and frees the batch once the other such stage is done with it
// too. After an error it only frees batches.
func (s *levelSpool) follow(in <-chan *spoolBatch, fn func(e *spoolEntry) error) {
	for b := range in {
		if fn != nil && !s.failed.Load() {
			for i := range b.rows {
				if err := fn(&b.rows[i]); err != nil {
					s.fail(err)

					break
				}
			}
		}
		if b.pending.Add(-1) == 0 {
			s.free <- b
		}
	}
}

// write adds e's record to its depth's file.
func (s *levelSpool) write(e *spoolEntry) error {
	return s.add(e.depth, &e.rec)
}

// stop sends the partly filled batch, ends the stages and returns their
// first error. Idempotent.
func (s *levelSpool) stop() error {
	if s.stopped {
		return s.err
	}
	s.stopped = true
	if s.started {
		if len(s.batch.rows) > 0 {
			s.full <- s.batch
		}
		close(s.full)
		s.stages.Wait()
	}
	// A slot for any next after the stop, which commit then refuses.
	s.batch = &spoolBatch{rows: make([]spoolEntry, 0, 1)}

	return s.err
}

// spoolFile is one depth's record stream.
type spoolFile struct {
	path string
	f    *os.File // nil once finished, and past bigSpoolDepths
	w    io.Writer
	buf  []byte // records not yet written
	// crcAt is buf's first byte not in the last mark's checksum.
	crcAt int
	code  spoolCode
	// marks holds a mark every markEvery rows, from the first.
	marks []spoolMark
	// The rows and bytes written, and those rows' tier counts.
	rows, size uint64
	tiers      format.TierCounts
}

// spoolMark is where a row whose index within its depth is a multiple
// of markEvery starts in its depth's file, and the tier counts of the
// depth's rows before it: what places the tier rows from the mark on.
type spoolMark struct {
	off   uint64
	tiers format.TierCounts
	// crc is the CRC-32C of the bytes from off to the next mark.
	crc uint32
}

// spoolCode is what a depth's next record is coded against, in the
// writer and the reader: the rows since the last mark, which starts it
// over.
type spoolCode struct {
	child, parent, mask, count uint64 // the last record's
	seg                        uint32 // the highest segment ID
	rows                       uint64
}

// A record is a control byte, then the fields it does not give:
//
//	bits 0-1  the first child's index less the last record's: 0, 1, or
//	          spoolVarint for a uvarint
//	bits 2-3  the parent's index less the last record's, likewise
//	bit 4     the tier mask is the last record's
//	bit 5     the count is the last record's
//	bits 6-7  the segment ID: spoolSegNext, one over the highest yet;
//	          spoolSegGap, further over it, by a uvarint;
//	          spoolSegID, the uvarint itself
//
// Then the bytes, and the tier slots but the last.
const (
	spoolVarint    = 2
	spoolSameMask  = 1 << 4
	spoolSameCount = 1 << 5
	spoolSegNext   = 0
	spoolSegGap    = 1 << 6
	spoolSegID     = 2 << 6
	spoolSegBits   = 3 << 6
	// MaxSpoolRecord is more than any record takes.
	maxSpoolRecord = (8 + 2*int(tiers.NumSlots)) * binary.MaxVarintLen64
)

// append appends r's record to dst and moves on to it.
func (c *spoolCode) append(dst []byte, r *spoolRecord) []byte {
	at := len(dst)
	dst = append(dst, 0)
	var h byte
	if d := r.childLocal - c.child; d < spoolVarint {
		h = byte(d)
	} else {
		h = spoolVarint
		dst = binary.AppendUvarint(dst, d)
	}
	if d := r.parentLocal - c.parent; d < spoolVarint {
		h |= byte(d) << 2
	} else {
		h |= spoolVarint << 2
		dst = binary.AppendUvarint(dst, d)
	}
	if r.tierMask == c.mask {
		h |= spoolSameMask
	} else {
		dst = binary.AppendUvarint(dst, r.tierMask)
	}
	if r.count == c.count {
		h |= spoolSameCount
	} else {
		dst = binary.AppendUvarint(dst, r.count)
	}
	switch {
	case r.segID == c.seg+1:
		c.seg = r.segID
	case r.segID > c.seg:
		h |= spoolSegGap
		dst = binary.AppendUvarint(dst, uint64(r.segID-c.seg))
		c.seg = r.segID
	default:
		h |= spoolSegID
		dst = binary.AppendUvarint(dst, uint64(r.segID))
	}
	dst[at] = h
	dst = binary.AppendUvarint(dst, r.bytes)
	for _, v := range r.tiers[:max(len(r.tiers)-2, 0)] {
		dst = binary.AppendUvarint(dst, v)
	}
	c.child, c.parent, c.mask, c.count = r.childLocal, r.parentLocal, r.tierMask, r.count

	return dst
}

// spoolMarkRows is the rows between marks: 40 B of marks per 16Ki rows,
// about 2.5 MiB at a billion prefixes, and runs short enough that the
// replay's last ones leave its workers idle a few milliseconds at most.
const spoolMarkRows = 1 << 14

// The buffers ahead of the depths' files: levelSpoolBufSize for the
// first bigSpoolDepths depths, deepSpoolBufSize for the rest.
const (
	levelSpoolBufSize = 256 << 10
	deepSpoolBufSize  = 8 << 10
	bigSpoolDepths    = 32
)

// maxPrefixDepth is the most slashes an S3 key has.
const maxPrefixDepth = maxKeyBytes

// appendFile is a file opened for each Write, which appends to it.
type appendFile string

func (p appendFile) Write(b []byte) (int, error) {
	f, err := os.OpenFile(string(p), os.O_CREATE|os.O_WRONLY|os.O_APPEND, format.FilePerm)
	if err != nil {
		return 0, err //nolint:wrapcheck // the caller names the spool
	}
	n, err := f.Write(b)

	return n, errors.Join(err, f.Close())
}

// spoolRecord is one prefix as Finalize needs it. Child and parent are
// indexes within their own depth (the next and the previous); Finalize
// adds the depth's first row once every depth's size is known.
type spoolRecord struct {
	count, bytes uint64
	childLocal   uint64 // the prefix's first child, within depth+1
	parentLocal  uint64 // the parent, within depth-1; 0 for the root
	// tiers holds the values of the tier slots in tierMask, which add up
	// to count and bytes, as format.TierStatsPlan.Add gives them, in a
	// buffer the record's filler owns.
	tiers    []uint64
	segID    uint32
	tierMask uint64
}

func (s *levelSpool) file(depth int) (*spoolFile, error) {
	for len(s.depths) <= depth {
		d := len(s.depths)
		path := filepath.Join(s.dir, fmt.Sprintf("level_%03d.spool", d))
		if d >= bigSpoolDepths {
			s.depths = append(s.depths, &spoolFile{path: path, w: appendFile(path), buf: make([]byte, 0, deepSpoolBufSize)})

			continue
		}
		f, err := os.Create(path)
		if err != nil {
			return nil, fmt.Errorf("create level spool %d: %w", d, err)
		}
		s.depths = append(s.depths, &spoolFile{path: path, f: f, w: f, buf: make([]byte, 0, levelSpoolBufSize)})
	}

	return s.depths[depth], nil
}

// add appends r to depth's records.
func (s *levelSpool) add(depth int, r *spoolRecord) error {
	sf, err := s.file(depth)
	if err != nil {
		return err
	}
	if sf.rows%s.markEvery == 0 {
		sf.checksum()
		sf.marks = append(sf.marks, spoolMark{off: sf.size, tiers: sf.tiers})
		sf.code = spoolCode{}
	}
	if cap(sf.buf)-len(sf.buf) < maxSpoolRecord {
		if err := sf.flush(); err != nil {
			return fmt.Errorf("write level spool %d: %w", depth, err)
		}
	}
	start := len(sf.buf)
	sf.buf = sf.code.append(sf.buf, r)
	sf.rows++
	sf.size += uint64(len(sf.buf) - start)
	if s.tally != nil {
		s.tally(&sf.tiers, r.tierMask)
	}

	return nil
}

// checksum adds the records since the last call to the last mark's
// checksum.
func (sf *spoolFile) checksum() {
	if len(sf.marks) > 0 {
		m := &sf.marks[len(sf.marks)-1]
		m.crc = crc32.Update(m.crc, scratchCRC, sf.buf[sf.crcAt:])
	}
	sf.crcAt = len(sf.buf)
}

func (sf *spoolFile) flush() error {
	sf.checksum()
	_, err := sf.w.Write(sf.buf)
	sf.buf, sf.crcAt = sf.buf[:0], 0

	return err //nolint:wrapcheck // the caller names the spool
}

// finish writes the rows still with the writer, flushes every depth's
// stream and closes its file for reading.
func (s *levelSpool) finish() error {
	if err := s.stop(); err != nil {
		return err
	}
	for d, sf := range s.depths {
		err := sf.flush()
		if sf.f != nil {
			err = errors.Join(err, sf.f.Close())
		}
		sf.f, sf.w, sf.buf = nil, nil, nil
		if err != nil {
			return fmt.Errorf("close level spool %d: %w", d, err)
		}
	}

	return nil
}

// spoolReader reads sections of the depths' files, a depth's records in
// the order they were added, all through one buffer.
type spoolReader struct {
	f     *os.File
	in    readWindow
	src   spoolSource
	code  spoolCode
	every uint64 // the rows between marks
	depth int
	ended bool // in holds the stream's last bytes
}

// spoolSource reads bytes [off, end) of a depth's file, which start at a
// mark, and checks those between marks against their checksums. It fails
// instead of returning the last bytes before a mark that differ.
type spoolSource struct {
	f        *os.File
	marks    []spoolMark // from off's
	off, end uint64
	crc      uint32
}

func (s *spoolSource) Read(b []byte) (int, error) {
	if s.off == s.end {
		return 0, io.EOF
	}
	stop := s.end
	if len(s.marks) > 1 {
		stop = min(stop, s.marks[1].off)
	}
	n, err := s.f.ReadAt(b[:min(uint64(len(b)), stop-s.off)], int64(s.off))
	s.off += uint64(n)
	s.crc = crc32.Update(s.crc, scratchCRC, b[:n])
	if s.off < stop {
		if errors.Is(err, io.EOF) {
			err = errSpoolTruncated
		}

		return n, err
	}
	if s.crc != s.marks[0].crc {
		return 0, errSpoolChecksum
	}
	s.marks, s.crc = s.marks[1:], 0

	return n, nil
}

// errSpoolChecksum means a spool file's bytes are not those written.
var errSpoolChecksum = errors.New("level spool checksum differs")

func newSpoolReader() *spoolReader {
	return &spoolReader{in: readWindow{r: bufio.NewReaderSize(nil, levelSpoolBufSize)}}
}

// open has r read depth's records in bytes [off, end) of its file, from
// one mark to another or the file's end: io.EOF after the last. Close it
// before the next open.
func (r *spoolReader) open(s *levelSpool, depth int, off, end uint64) error {
	f, err := os.Open(s.depths[depth].path)
	if err != nil {
		return fmt.Errorf("open level spool %d: %w", depth, err)
	}
	marks := s.depths[depth].marks
	first := sort.Search(len(marks), func(i int) bool { return marks[i].off >= off })
	r.f, r.depth, r.code, r.every, r.ended = f, depth, spoolCode{}, s.markEvery, false
	r.src = spoolSource{f: f, marks: marks[first:], off: off, end: end}
	r.in.r.Reset(&r.src)
	r.in.buf, r.in.off = nil, 0

	return nil
}

// openDepth has r read all of depth's records.
func (r *spoolReader) openDepth(s *levelSpool, depth int) error {
	return r.open(s, depth, 0, s.depths[depth].size)
}

// next decodes the next record into rec, its tier values appended to
// vals: io.EOF after the last.
func (r *spoolReader) next(rec *spoolRecord, vals []uint64) ([]uint64, error) {
	vals, err := r.read(rec, vals)
	if err != nil && !errors.Is(err, io.EOF) {
		return vals, fmt.Errorf("read level spool %d: %w", r.depth, err)
	}

	return vals, err
}

// read decodes the next record into rec, its tier values appended to
// vals: io.EOF at a clean end of the stream, errSpoolTruncated inside a
// record.
func (r *spoolReader) read(rec *spoolRecord, vals []uint64) ([]uint64, error) {
	if len(r.in.rest()) < maxSpoolRecord && !r.ended {
		err := r.in.refill(maxSpoolRecord)
		if r.ended = errors.Is(err, io.EOF); err != nil && !r.ended {
			return vals, err
		}
	}
	if len(r.in.rest()) == 0 {
		return vals, io.EOF
	}
	if r.code.rows == r.every {
		r.code = spoolCode{}
	}
	r.code.rows++
	n, vals, err := r.code.decode(r.in.rest(), rec, vals)
	if err != nil {
		return vals, err
	}
	r.in.advance(n)

	return vals, nil
}

func (r *spoolReader) close() error {
	if err := r.f.Close(); err != nil {
		return fmt.Errorf("close level spool %d: %w", r.depth, err)
	}

	return nil
}

// remove deletes depth's file once it has been read.
func (s *levelSpool) remove(depth int) error {
	return removeIfExists(s.depths[depth].path)
}

// errSpoolTruncated reports a record cut short: the stream ended inside
// it.
var errSpoolTruncated = errors.New("level spool record truncated")

// decode decodes the record at the start of buf, moves on to it and
// returns its length, its tier values appended to vals; r.tiers is them.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (c *spoolCode) decode(buf []byte, r *spoolRecord, vals []uint64) (int, []uint64, error) {
	at, bad := 1, false
	next := func() uint64 {
		if at < len(buf) && buf[at] < 0x80 {
			at++

			return uint64(buf[at-1])
		}
		v, k := binary.Uvarint(buf[min(at, len(buf)):])
		if k <= 0 {
			bad = true

			return 0
		}
		at += k

		return v
	}
	h := buf[0]
	child, parent := uint64(h&3), uint64(h>>2&3)
	if child >= spoolVarint {
		child = next()
	}
	if parent >= spoolVarint {
		parent = next()
	}
	c.child += child
	c.parent += parent
	if h&spoolSameMask == 0 {
		c.mask = next()
	}
	if h&spoolSameCount == 0 {
		c.count = next()
	}
	var seg uint64
	switch h & spoolSegBits {
	case spoolSegNext:
		seg = uint64(c.seg) + 1
	case spoolSegGap:
		seg = uint64(c.seg) + next()
	default:
		seg = next()
	}
	if seg > math.MaxUint32 {
		return 0, vals, fmt.Errorf("%w: segment ID %d", errSpoolTruncated, seg)
	}
	c.seg = max(c.seg, uint32(seg))
	if c.mask>>tiers.NumSlots != 0 {
		return 0, vals, fmt.Errorf("%w: tier mask %#x", errSpoolTruncated, c.mask)
	}
	r.count, r.bytes, r.childLocal, r.parentLocal = c.count, next(), c.child, c.parent
	r.segID, r.tierMask = uint32(seg), c.mask
	start := len(vals)
	if c.mask != 0 {
		count, size := r.count, r.bytes
		for range bits.OnesCount64(c.mask) - 1 {
			n, b := next(), next()
			count -= n
			size -= b
			vals = append(vals, n, b)
		}
		vals = append(vals, count, size)
	}
	if bad {
		return 0, vals[:start], errSpoolTruncated
	}
	r.tiers = vals[start:len(vals):len(vals)]

	return at, vals, nil
}

// close stops the writer, closes every depth's file and removes it:
// after a failed build, or the depth files writeLevels left behind
// after a failure. Idempotent.
func (s *levelSpool) close() error {
	errs := []error{s.stop()}
	for _, sf := range s.depths {
		if sf.f != nil {
			errs = append(errs, sf.f.Close())
			sf.f = nil
		}
		errs = append(errs, removeIfExists(sf.path))
	}
	s.depths = nil

	return errors.Join(errs...)
}

func removeIfExists(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove %s: %w", filepath.Base(path), err)
	}

	return nil
}
