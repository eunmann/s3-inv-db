// Package extsort provides a pure-Go external sort backend for building S3 inventory indexes.
//
// The package implements a chunked prefix aggregation pipeline with external merge sort:
//  1. Stream S3 inventory rows (CSV or Parquet) and aggregate per-prefix statistics in bounded memory.
//  2. When memory threshold is reached, sort and flush to temporary run files.
//  3. K-way merge all run files to produce a globally sorted, aggregated stream.
//  4. Build the final index (columnar arrays + MPHF) in a single streaming pass.
//
// This package does not use CGO or SQLite, making it suitable for pure-Go deployments.
package extsort

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"runtime"
	"slices"
	"strings"
	"unsafe"

	"github.com/eunmann/s3-inv-db/pkg/extsort/events"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// RowIterator yields PrefixRows in sorted order; Next returns io.EOF
// once exhausted. Remaining returns an upper-bound row count (0 if
// unknown) so the IndexBuilder can pre-size its arrays.
type RowIterator interface {
	Next() (*PrefixRow, error)
	Remaining() uint64
}

// PrefixRow is one prefix's statistics on their way through the external
// sort. Old and OldBytes are the noncurrent versions' part of Count and
// TotalBytes. Classes splits all four by storage class, ascending; it is
// empty when every object is in Class, otherwise the lowest of them.
//
// A row owns Classes' array and reuses it, so a copy of the struct may
// not outlive the row's next use: copyFrom copies the list too.
type PrefixRow struct {
	Prefix     string
	Count      uint64
	TotalBytes uint64
	Old        uint64
	OldBytes   uint64
	Classes    []tiers.ClassStats
	Depth      uint16
	Class      tiers.ID
}

// total returns the row's totals as its only class's.
func (r *PrefixRow) total() tiers.ClassStats {
	return tiers.ClassStats{Count: r.Count, Bytes: r.TotalBytes, Old: r.Old, OldBytes: r.OldBytes, Class: r.Class}
}

// appendClasses appends what the row holds in each class to dst.
func (r *PrefixRow) appendClasses(dst []tiers.ClassStats) []tiers.ClassStats {
	if len(r.Classes) == 0 {
		return append(dst, r.total())
	}

	return append(dst, r.Classes...)
}

// copyFrom makes r a copy of src, in r's own class list.
func (r *PrefixRow) copyFrom(src *PrefixRow) {
	classes := r.Classes[:0]
	*r = *src
	r.Classes = classes
	r.Classes = append(r.Classes, src.Classes...)
}

// Merge adds other's counts and bytes to r; Prefix and Depth are left
// untouched.
func (r *PrefixRow) Merge(other *PrefixRow) {
	switch {
	case len(other.Classes) > 0:
		for i := range other.Classes {
			r.addClass(&other.Classes[i])
		}
	case len(r.Classes) > 0 || r.Class != other.Class:
		t := other.total()
		r.addClass(&t)
	}
	r.Count += other.Count
	r.TotalBytes += other.TotalBytes
	r.Old += other.Old
	r.OldBytes += other.OldBytes
}

// addClass adds c to the row's class list, but not to its totals: a row
// with one class gets a list of it first.
func (r *PrefixRow) addClass(c *tiers.ClassStats) {
	if len(r.Classes) == 0 {
		r.Classes = append(r.Classes, r.total())
	}
	i := len(r.Classes)
	for i > 0 && r.Classes[i-1].Class > c.Class {
		i--
	}
	if i > 0 && r.Classes[i-1].Class == c.Class {
		r.Classes[i-1].Add(c)

		return
	}
	r.Classes = slices.Insert(r.Classes, i, *c)
	r.Class = r.Classes[0].Class
}

// classBuffer backs the class lists of a batch of rows, so a batch holds
// a fixed number of classes however many its rows have.
type classBuffer struct {
	all, free []tiers.ClassStats
}

func newClassBuffer(n int) classBuffer {
	b := classBuffer{all: make([]tiers.ClassStats, n)}
	b.reset()

	return b
}

// reset takes back every list.
func (b *classBuffer) reset() { b.free = b.all[:0] }

// lend gives row an empty list with room for every class, or returns
// false when there is none left. Call keep once the row is filled.
func (b *classBuffer) lend(row *PrefixRow) bool {
	row.Classes = b.free

	return cap(b.free) >= int(tiers.NumTiers)
}

// keep takes back what row's list has not used.
func (b *classBuffer) keep(row *PrefixRow) {
	n := len(row.Classes)
	row.Classes = row.Classes[:n:n]
	b.free = b.free[n:n]
}

// A run record is the row in varints, its prefix front-coded against the
// previous record of the same run:
//
//	shared    uvarint  bytes of the previous prefix this one starts with
//	suffixLen uvarint
//	suffix    suffixLen bytes
//	depth     uvarint  twice the depth, plus one if the row has
//	                   noncurrent versions
//	classes   uvarint  bit c set for each storage class it has
//	per class, ascending:
//	  count   uvarint
//	  old     uvarint  only in a row with noncurrent versions
//	  bytes   uvarint  the current objects', unless old is count
//	  bytes   uvarint  the noncurrent versions', unless old is 0
//
// The totals are the classes' sums.

// errRunRecordCorrupt means a run record cannot be decoded.
var errRunRecordCorrupt = errors.New("corrupt run record")

// encodeRunRecord appends row's record, front-coded against prev, to dst.
func encodeRunRecord(dst []byte, prev string, row *PrefixRow) []byte {
	shared := sharedPrefixLen(prev, row.Prefix)

	return encodeRunRecordShared(dst, shared, row.Prefix[shared:], row)
}

// encodeRunRecordShared appends the record of row whose prefix is the
// previous record's first shared bytes followed by suffix; row.Prefix
// is not read.
func encodeRunRecordShared(dst []byte, shared int, suffix string, row *PrefixRow) []byte {
	dst = binary.AppendUvarint(dst, uint64(shared))
	dst = binary.AppendUvarint(dst, uint64(len(suffix)))
	dst = append(dst, suffix...)
	old := row.Old != 0
	depth := uint64(row.Depth) << 1
	if old {
		depth |= 1
	}
	dst = binary.AppendUvarint(dst, depth)
	if len(row.Classes) == 0 {
		dst = binary.AppendUvarint(dst, 1<<row.Class)

		return appendRecordClass(dst, old, row.Count, row.TotalBytes, row.Old, row.OldBytes)
	}
	var mask uint64
	for i := range row.Classes {
		mask |= 1 << row.Classes[i].Class
	}
	dst = binary.AppendUvarint(dst, mask)
	for i := range row.Classes {
		c := &row.Classes[i]
		dst = appendRecordClass(dst, old, c.Count, c.Bytes, c.Old, c.OldBytes)
	}

	return dst
}

// appendRecordClass appends what a run record holds of one class.
func appendRecordClass(dst []byte, rowHasOld bool, count, size, old, oldSize uint64) []byte {
	dst = binary.AppendUvarint(dst, count)
	if rowHasOld {
		dst = binary.AppendUvarint(dst, old)
	}
	if old != count {
		dst = binary.AppendUvarint(dst, size-oldSize)
	}
	if old != 0 {
		dst = binary.AppendUvarint(dst, oldSize)
	}

	return dst
}

// sharedPrefixLen returns the length of a and b's common prefix. A run's
// prefixes share most of their path with the previous one, so it
// compares eight bytes at a time: byte by byte, this was 7% of a deep
// build's CPU.
func sharedPrefixLen(a, b string) int {
	n := min(len(a), len(b))
	i := 0
	for ; i+8 <= n; i += 8 {
		if x := load64(a, i) ^ load64(b, i); x != 0 {
			return i + bits.TrailingZeros64(x)/8
		}
	}
	for i < n && a[i] == b[i] {
		i++
	}

	return i
}

// load64 reads s[i:i+8] as a little-endian word, without copying.
func load64(s string, i int) uint64 {
	return binary.LittleEndian.Uint64(unsafe.Slice(unsafe.StringData(s[i:]), 8))
}

// runRecordWindow is the least of a run's stream a refill makes sure is
// buffered: more than any record of a key S3 allows (maxKeyBytes) needs,
// and small enough that the bytes decoded were read into the buffer
// recently.
const runRecordWindow = 4 << 10

// runRecordDecoder reads a run's records from a buffered stream. It
// decodes them from the read buffer in place, not byte by byte through
// the reader, and carves the prefixes from an arena, so no row aliases
// the buffer: reading varints a byte per call and allocating each prefix
// were most of a sorted build's serial final merge.
type runRecordDecoder struct {
	in    readWindow
	prev  string // the last prefix read
	arena prefixArena
}

// next reads the next record into row and returns how many bytes of the
// previous record's prefix it is coded as starting with (it may share
// more): io.EOF when the stream ends before a record,
// errRunRecordCorrupt when it ends inside one.
func (d *runRecordDecoder) next(row *PrefixRow) (int, error) {
	rec, err := decodeRunRecord(d.in.rest(), d.prev, &d.arena, row)
	if errors.Is(err, errRunRecordShort) {
		rec, err = d.refill(row)
	}
	if err != nil {
		return 0, err
	}
	d.in.advance(rec.size)
	d.prev = row.Prefix

	return rec.shared, nil
}

// refill decodes the record that runs past the window into row after
// refilling the window.
func (d *runRecordDecoder) refill(row *PrefixRow) (decodedRecord, error) {
	readErr := d.in.refill(runRecordWindow)
	if len(d.in.rest()) == 0 {
		if errors.Is(readErr, io.EOF) {
			return decodedRecord{}, io.EOF
		}

		return decodedRecord{}, fmt.Errorf("read run record: %w", readErr)
	}
	rec, err := decodeRunRecord(d.in.rest(), d.prev, &d.arena, row)
	if errors.Is(err, errRunRecordShort) && readErr == nil {
		// Longer than what is buffered: fill the whole buffer.
		readErr = d.in.refill(d.in.r.Size())
		rec, err = decodeRunRecord(d.in.rest(), d.prev, &d.arena, row)
	}
	if !errors.Is(err, errRunRecordShort) {
		return rec, err
	}
	switch {
	case readErr == nil:
		return decodedRecord{}, fmt.Errorf("%w: a record longer than the %d-byte read buffer", errRunRecordCorrupt, d.in.r.Size())
	case !errors.Is(readErr, io.EOF):
		return decodedRecord{}, fmt.Errorf("read run record: %w", readErr)
	}

	return decodedRecord{}, fmt.Errorf("%w: stream ends inside a record", errRunRecordCorrupt)
}

// errRunRecordShort means the bytes end inside the record.
var errRunRecordShort = errors.New("run record continues past the bytes given")

// decodedRecord is a decoded record's length and how many bytes of the
// previous prefix its prefix starts with.
type decodedRecord struct {
	size, shared int
}

// decodeRunRecord decodes the record at the start of b, front-coded
// against prev, into row: errRunRecordShort when b ends inside it. The
// prefix comes from arena.
func decodeRunRecord(b []byte, prev string, arena *prefixArena, row *PrefixRow) (decodedRecord, error) {
	c := recordCursor{b: b}
	shared, suffixLen := c.uvarint(), c.uvarint()
	if err := c.check("prefix lengths"); err != nil {
		return decodedRecord{}, err
	}
	if shared > uint64(len(prev)) || suffixLen > math.MaxInt32 {
		return decodedRecord{}, fmt.Errorf("%w: %d shared of %d bytes, suffix %d", errRunRecordCorrupt, shared, len(prev), suffixLen)
	}
	if suffixLen > uint64(len(b)-c.off) {
		return decodedRecord{}, errRunRecordShort
	}
	*row = PrefixRow{Classes: row.Classes[:0]}
	if n := int(shared + suffixLen); n > 0 {
		p := arena.alloc(n)
		copy(p, prev[:shared])
		copy(p[shared:], b[c.off:c.off+int(suffixLen)])
		row.Prefix = unsafe.String(unsafe.SliceData(p), n)
	}
	c.off += int(suffixLen)
	depth, mask := c.uvarint(), c.uvarint()
	if err := c.check("depth and classes"); err != nil {
		return decodedRecord{}, err
	}
	if depth>>1 > math.MaxUint16 {
		return decodedRecord{}, fmt.Errorf("%w: depth %d", errRunRecordCorrupt, depth>>1)
	}
	if mask == 0 || mask>>tiers.NumTiers != 0 {
		return decodedRecord{}, fmt.Errorf("%w: classes %#x", errRunRecordCorrupt, mask)
	}
	row.Depth, row.Class = uint16(depth>>1), tiers.ID(bits.TrailingZeros64(mask))
	several := mask&(mask-1) != 0
	for m := mask; m != 0; m &= m - 1 {
		v := c.class(depth&1 != 0)
		row.Count += v.Count
		row.TotalBytes += v.Bytes
		row.Old += v.Old
		row.OldBytes += v.OldBytes
		if several {
			v.Class = tiers.ID(bits.TrailingZeros64(m))
			row.Classes = append(row.Classes, v)
		}
	}
	if err := c.check("counts"); err != nil {
		return decodedRecord{}, err
	}

	return decodedRecord{size: c.off, shared: int(shared)}, nil
}

// recordCursor reads a record's varints from b at off. A read past the
// end marks it short; an overlong varint, or more noncurrent versions
// than objects, bad. The reads after a short or overlong one return 0,
// and check reports it.
type recordCursor struct {
	b          []byte
	off        int
	short, bad bool
}

func (c *recordCursor) uvarint() uint64 {
	// Most fields (lengths, depth, mask, small counts) fit in one byte.
	if c.off < len(c.b) && c.b[c.off] < 0x80 {
		c.off++

		return uint64(c.b[c.off-1])
	}
	v, k := binary.Uvarint(c.b[c.off:])
	if k <= 0 {
		c.short = c.short || k == 0
		c.bad = c.bad || k < 0
		c.off = len(c.b)

		return 0
	}
	c.off += k

	return v
}

// class reads what appendRecordClass wrote.
func (c *recordCursor) class(rowHasOld bool) tiers.ClassStats {
	v := tiers.ClassStats{Count: c.uvarint()}
	if rowHasOld {
		v.Old = c.uvarint()
		c.bad = c.bad || v.Old > v.Count
	}
	if v.Old != v.Count {
		v.Bytes = c.uvarint()
	}
	if v.Old != 0 {
		v.OldBytes = c.uvarint()
		v.Bytes += v.OldBytes
	}

	return v
}

// check returns the error the reads of what so far met, if any.
func (c *recordCursor) check(what string) error {
	switch {
	case c.bad:
		return fmt.Errorf("%w: %s: bad varint", errRunRecordCorrupt, what)
	case c.short:
		return errRunRecordShort
	}

	return nil
}

// prefixArena carves prefix strings from shared chunks, one allocation
// per chunk instead of one per row. Bytes handed out are never written
// again, and a chunk lives while any string in it does: the merge and
// the index builder hold a few rows at a time, so a few chunks.
type prefixArena struct {
	free []byte
}

// prefixArenaChunk is an arena chunk's size; a prefix longer than an
// eighth of it gets its own allocation, so a chunk wastes little.
const prefixArenaChunk = 16 << 10

func (a *prefixArena) alloc(n int) []byte {
	if n > len(a.free) {
		if n > prefixArenaChunk/8 {
			return make([]byte, n)
		}
		a.free = make([]byte, prefixArenaChunk)
	}
	p := a.free[:n:n]
	a.free = a.free[n:]

	return p
}

// SortPrefixRows sorts a slice of PrefixRows by prefix in lexicographic
// order, through (prefix, row) pairs: comparing through the row pointers
// would load a row from scattered memory for every comparison.
func SortPrefixRows(rows []*PrefixRow) {
	keyed := make([]keyedRow, len(rows))
	for i, r := range rows {
		keyed[i] = keyedRow{prefix: r.Prefix, row: r}
	}
	slices.SortFunc(keyed, func(a, b keyedRow) int {
		return strings.Compare(a.prefix, b.prefix)
	})
	for i := range keyed {
		rows[i] = keyed[i].row
	}
}

// keyedRow is a row with its prefix beside the pointer, for sorting.
type keyedRow struct {
	prefix string
	row    *PrefixRow
}

// Config holds pipeline configuration. Grouped into substructs by
// concern: Merge concurrency, Observe (progress+events).
type Config struct {
	Observe  ObserveConfig
	TempDir  string
	Merge    MergeConfig
	MaxDepth int
	// AllowAnomalies builds even when inventory rows can't be read
	// exactly (s3inventory.Anomalies): they are skipped or indexed with
	// size 0 and logged. Off by default: such a build would report
	// numbers that differ from a direct scan of the inventory.
	AllowAnomalies bool
	// TransientOutput marks the output directory as a working copy the
	// caller uploads elsewhere and then removes, so publishing it skips
	// making its files durable on local disk. A crash leaves only a
	// hidden directory nothing reads as an index; the uploaded copy is
	// the durable one.
	TransientOutput bool
}

// ErrKeyTooLong is returned for an inventory row whose key is longer than
// S3 allows: the build packs lengths and depths for keys up to that.
var ErrKeyTooLong = errors.New("object key too long")

// maxKeyBytes is the longest key S3 allows.
const maxKeyBytes = 1024

// ErrInventoryAnomalies is returned when an inventory chunk has rows
// that can't be read exactly and Config.AllowAnomalies is off.
var ErrInventoryAnomalies = errors.New("inventory rows can't be read exactly")

// ErrChunkSizeMismatch is returned when a downloaded inventory chunk's
// size differs from the size its manifest lists: a truncated or
// replaced file would silently drop or change rows.
var ErrChunkSizeMismatch = errors.New("inventory chunk size differs from its manifest")

// MergeConfig tunes the K-way merge phase.
type MergeConfig struct {
	// NumWorkers: concurrent merge workers. Default max(GOMAXPROCS/2, 1).
	// Under GOMEMLIMIT the merger lowers it so every disk round's open
	// readers fit the same budget as the final merge's.
	NumWorkers int

	// MaxFanIn: runs merged per worker. Higher = fewer rounds, more
	// memory per worker. Default 16.
	MaxFanIn int
}

// withDefaults replaces unset (or, for MaxFanIn, unusable) fields with
// DefaultConfig's.
func (c MergeConfig) withDefaults() MergeConfig {
	def := DefaultConfig().Merge
	if c.NumWorkers <= 0 {
		c.NumWorkers = def.NumWorkers
	}
	if c.MaxFanIn <= 1 {
		c.MaxFanIn = def.MaxFanIn
	}

	return c
}

// ObserveConfig wires optional progress + event consumers.
type ObserveConfig struct {
	// OnProgress fires on phase transitions, once per ingest chunk, and
	// as the finalize steps advance. Done/Total are zero on transitions.
	OnProgress events.ProgressFunc

	// EventBus, when non-nil, receives structured events. Caller owns
	// its lifecycle; the pipeline does not Close it.
	EventBus *events.Bus
}

// DefaultConfig returns a Config with sensible defaults based on the
// current machine. Concurrency is derived from runtime.GOMAXPROCS per
// the pipeline's "throughput scales with instance size" contract:
// unlike NumCPU it honours a container CPU quota. The process memory
// limit is governed by GOMEMLIMIT (see sysmem.ApplyMemoryLimit) rather
// than a fractional partition here.
func DefaultConfig() Config {
	return Config{
		TempDir:  "",
		MaxDepth: 0,
		Merge: MergeConfig{
			NumWorkers: mergeWorkerCount(runtime.GOMAXPROCS(0)),
			MaxFanIn:   16,
		},
	}
}

func mergeWorkerCount(procs int) int {
	return max(procs/2, 1)
}
