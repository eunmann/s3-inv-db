package extsort

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"strings"
	"unsafe"

	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/klauspost/compress/zstd"
)

// A run file's rows are written in blocks of about columnBlockBytes, each
// block as three columns, compressed one by one:
//
//	small  a header byte per row, then the numbers coding its prefix
//	text   the last segment of each prefix, up to its slash
//	stats  what the header byte does not say of the row's counts and bytes
//
// The names, the repeating small numbers and the nearly random byte
// totals then each get codes of their own; in one stream they spoil one
// another's.
//
//	header   bits 0-4  the class; columnSame: the previous row's class,
//	                   counts and bytes; columnMask: stats has the classes
//	         bit 5     the row has noncurrent versions
//	         bit 6     one object, or one and one noncurrent version
//	         bit 7     the suffix is not one segment: small has its length
//	small    shared uvarint, then with bit 7 the suffix's length
//
// A row's depth is its prefix's slashes. A block is its header, then the
// columns; a block without rows ends the file.
const (
	columnSame  = 30
	columnMask  = 31
	columnClass = 31
	columnOld   = 1 << 5
	columnOne   = 1 << 6
	columnMulti = 1 << 7

	numColumns       = 3
	columnBlockBytes = 128 << 10
	// A block's header: a CRC-32C of all that follows, the rows before
	// the block and in it, and each column's length decoded and stored;
	// equal lengths mean it is stored as it is.
	columnHeaderBytes = 4 + 8 + 4 + numColumns*8
	// MaxColumnBytes is more than any column of a block holds: a block's
	// target and its last row.
	maxColumnBytes = columnBlockBytes + 64<<10
)

//nolint:gochecknoglobals // a read-only table built once
var scratchCRC = crc32.MakeTable(crc32.Castagnoli)

// rowStats is what columnSame repeats: the counts of a row in one class.
type rowStats struct {
	count, bytes, old, oldBytes uint64
	class                       tiers.ID
	valid                       bool
}

// columnBlock is a block being encoded or decoded.
type columnBlock struct {
	small, text, stats []byte
}

func (b *columnBlock) cols() [numColumns]*[]byte {
	return [numColumns]*[]byte{&b.small, &b.text, &b.stats}
}

func (b *columnBlock) size() int { return len(b.small) + len(b.text) + len(b.stats) }

// columnEncoder writes a run file's blocks.
type columnEncoder struct {
	w     io.Writer
	comp  *zstd.Encoder
	block columnBlock
	out   []byte
	last  rowStats
	rows  uint64 // before the block
	n     uint32 // in it
}

// add implements rowSink.
func (c *columnEncoder) add(shared int, suffix string, row *PrefixRow) error {
	b := &c.block
	at := len(b.small)
	b.small = append(b.small, 0)
	b.small = binary.AppendUvarint(b.small, uint64(shared))
	var h byte
	if i := strings.IndexByte(suffix, '/'); i < 0 || i != len(suffix)-1 {
		h = columnMulti
		b.small = binary.AppendUvarint(b.small, uint64(len(suffix)))
	}
	b.text = append(b.text, suffix...)
	old := row.Old != 0
	if old {
		h |= columnOld
	}
	h |= c.addStats(row, old)
	b.small[at] = h
	c.n++
	if b.size() < columnBlockBytes {
		return nil
	}

	return c.flush()
}

func (c *columnEncoder) addStats(row *PrefixRow, old bool) byte {
	b := &c.block
	if len(row.Classes) != 0 {
		c.last.valid = false
		var mask uint64
		for i := range row.Classes {
			mask |= 1 << row.Classes[i].Class
		}
		b.stats = binary.AppendUvarint(b.stats, mask)
		for i := range row.Classes {
			s := &row.Classes[i]
			b.stats = appendRecordClass(b.stats, old, s.Count, s.Bytes, s.Old, s.OldBytes)
		}

		return columnMask
	}
	now := rowStats{row.Count, row.TotalBytes, row.Old, row.OldBytes, row.Class, true}
	if now == c.last {
		return columnSame
	}
	c.last = now
	h := byte(row.Class)
	switch {
	case row.Count == 1 && !old:
		b.stats = binary.AppendUvarint(b.stats, row.TotalBytes)
		h |= columnOne
	case row.Count == 2 && row.Old == 1:
		b.stats = binary.AppendUvarint(b.stats, row.TotalBytes-row.OldBytes)
		b.stats = binary.AppendUvarint(b.stats, row.OldBytes)
		h |= columnOne
	default:
		b.stats = appendRecordClass(b.stats, old, row.Count, row.TotalBytes, row.Old, row.OldBytes)
	}

	return h
}

// flush writes the block out.
func (c *columnEncoder) flush() error {
	var head [columnHeaderBytes]byte
	out := c.out[:0]
	out = append(out, head[:]...)
	binary.LittleEndian.PutUint64(out[4:], c.rows)
	binary.LittleEndian.PutUint32(out[12:], c.n)
	for i, col := range c.block.cols() {
		raw, start := *col, len(out)
		if len(raw) > 0 {
			out = c.comp.EncodeAll(raw, out)
		}
		if len(out)-start >= len(raw) {
			out = append(out[:start], raw...)
		}
		binary.LittleEndian.PutUint32(out[16+8*i:], uint32(len(raw)))
		binary.LittleEndian.PutUint32(out[20+8*i:], uint32(len(out)-start))
		*col = raw[:0]
	}
	binary.LittleEndian.PutUint32(out, crc32.Checksum(out[4:], scratchCRC))
	c.out = out
	c.rows += uint64(c.n)
	c.n = 0
	if _, err := c.w.Write(out); err != nil {
		return fmt.Errorf("write run block: %w", err)
	}

	return nil
}

// close writes the last block and the one that ends the file.
func (c *columnEncoder) close() error {
	if c.n > 0 {
		if err := c.flush(); err != nil {
			return err
		}
	}

	return c.flush()
}

// columnDecoder reads a run file's rows.
type columnDecoder struct {
	r     io.Reader
	comp  *zstd.Decoder
	block columnBlock
	in    []byte
	head  [columnHeaderBytes]byte
	small recordCursor
	stats recordCursor
	text  int
	left  uint32 // rows left in the block
	rows  uint64 // before the end of the block
	last  rowStats
	prev  string
	ends  []int // the lengths of prev's ancestors and itself, by depth less one
	arena prefixArena
}

// load reads the next block: io.EOF at the one that ends the file.
func (d *columnDecoder) load() error {
	if d.small.off != len(d.small.b) || d.stats.off != len(d.stats.b) || d.text != len(d.block.text) {
		return fmt.Errorf("%w: a block holds more than its rows", errRunRecordCorrupt)
	}
	if err := readRunBytes(d.r, d.head[:]); err != nil {
		return err
	}
	h := d.head[:]
	var stored int
	for i := range numColumns {
		raw, n := binary.LittleEndian.Uint32(h[16+8*i:]), binary.LittleEndian.Uint32(h[20+8*i:])
		if raw > maxColumnBytes || n > raw {
			return fmt.Errorf("%w: a column of %d bytes in %d", errRunRecordCorrupt, raw, n)
		}
		stored += int(n)
	}
	if cap(d.in) < stored {
		d.in = make([]byte, stored+stored/8)
	}
	in := d.in[:stored]
	if err := readRunBytes(d.r, in); err != nil {
		return err
	}
	if crc32.Update(crc32.Checksum(h[4:], scratchCRC), scratchCRC, in) != binary.LittleEndian.Uint32(h) {
		return fmt.Errorf("%w: a block's checksum differs", errRunRecordCorrupt)
	}
	if before := binary.LittleEndian.Uint64(h[4:]); before != d.rows {
		return fmt.Errorf("%w: a block after %d rows says %d", errRunRecordCorrupt, d.rows, before)
	}
	for i, col := range d.block.cols() {
		raw, n := int(binary.LittleEndian.Uint32(h[16+8*i:])), int(binary.LittleEndian.Uint32(h[20+8*i:]))
		if raw == n {
			*col = append((*col)[:0], in[:n]...)
		} else {
			out, err := d.comp.DecodeAll(in[:n], (*col)[:0])
			if err != nil {
				return fmt.Errorf("%w: decompress a column: %w", errRunRecordCorrupt, err)
			}
			if len(out) != raw {
				return fmt.Errorf("%w: a column of %d bytes, not %d", errRunRecordCorrupt, len(out), raw)
			}
			*col = out
		}
		in = in[n:]
	}
	d.left = binary.LittleEndian.Uint32(h[12:])
	d.rows += uint64(d.left)
	d.small, d.stats, d.text = recordCursor{b: d.block.small}, recordCursor{b: d.block.stats}, 0
	if d.left == 0 {
		return d.end()
	}

	return nil
}

// end checks that nothing follows the last block: io.EOF if so.
func (d *columnDecoder) end() error {
	if n, err := io.ReadFull(d.r, d.head[:1]); n > 0 {
		return fmt.Errorf("%w: run goes on after its last block", errRunRecordCorrupt)
	} else if !errors.Is(err, io.EOF) {
		return fmt.Errorf("read to the end of the run: %w", err)
	}

	return io.EOF
}

// readRunBytes fills b from r, a run file: errRunRecordCorrupt, never
// io.EOF, if it ends first.
func readRunBytes(r io.Reader, b []byte) error {
	switch _, err := io.ReadFull(r, b); {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return fmt.Errorf("%w: run cut short", errRunRecordCorrupt)
	case err != nil:
		return fmt.Errorf("read run: %w", err)
	}

	return nil
}

// next reads the next row into row and returns how many bytes of the
// previous row's prefix it is coded as starting with: io.EOF after the
// last.
func (d *columnDecoder) next(row *PrefixRow) (int, error) {
	for d.left == 0 {
		if err := d.load(); err != nil {
			return 0, err
		}
	}
	d.left--
	*row = PrefixRow{Classes: row.Classes[:0]}
	if d.small.off >= len(d.small.b) {
		return 0, fmt.Errorf("%w: a block ends early", errRunRecordCorrupt)
	}
	h := d.small.b[d.small.off]
	d.small.off++
	shared := d.small.uvarint()
	rest := d.block.text[d.text:]
	var n int
	if h&columnMulti != 0 {
		n = int(min(d.small.uvarint(), math.MaxInt32))
	} else {
		n = strings.IndexByte(unsafe.String(unsafe.SliceData(rest), len(rest)), '/') + 1
	}
	if shared > uint64(len(d.prev)) || n > len(rest) || n == 0 && h&columnMulti == 0 {
		return 0, fmt.Errorf("%w: %d shared of %d bytes, suffix %d of %d", errRunRecordCorrupt, shared, len(d.prev), n, len(rest))
	}
	if size := int(shared) + n; size > 0 {
		p := d.arena.alloc(size)
		copy(p, d.prev[:shared])
		copy(p[shared:], rest[:n])
		row.Prefix = unsafe.String(unsafe.SliceData(p), size)
	}
	d.text += n
	d.depth(int(shared), row)
	d.prev = row.Prefix
	if err := d.readStats(h, row); err != nil {
		return 0, err
	}
	if d.small.short || d.small.bad {
		return 0, fmt.Errorf("%w: prefix lengths", errRunRecordCorrupt)
	}

	return int(shared), nil
}

// depth sets row's depth: the slashes in what it shares with the
// previous row, whose ends d keeps, and those after.
func (d *columnDecoder) depth(shared int, row *PrefixRow) {
	for len(d.ends) > 0 && d.ends[len(d.ends)-1] > shared {
		d.ends = d.ends[:len(d.ends)-1]
	}
	for at := shared; at < len(row.Prefix); {
		i := strings.IndexByte(row.Prefix[at:], '/')
		if i < 0 {
			break
		}
		at += i + 1
		d.ends = append(d.ends, at)
	}
	row.Depth = uint16(len(d.ends))
}

func (d *columnDecoder) readStats(h byte, row *PrefixRow) error {
	old := h&columnOld != 0
	switch class := h & columnClass; class {
	case columnSame:
		if !d.last.valid {
			return fmt.Errorf("%w: no row to repeat", errRunRecordCorrupt)
		}
	case columnMask:
		d.last.valid = false
		mask := d.stats.uvarint()
		if mask == 0 || mask>>tiers.NumTiers != 0 {
			return fmt.Errorf("%w: classes %#x", errRunRecordCorrupt, mask)
		}
		row.Class = tiers.ID(bits.TrailingZeros64(mask))
		for ; mask != 0; mask &= mask - 1 {
			v := d.stats.class(old)
			row.Count += v.Count
			row.TotalBytes += v.Bytes
			row.Old += v.Old
			row.OldBytes += v.OldBytes
			v.Class = tiers.ID(bits.TrailingZeros64(mask))
			row.Classes = append(row.Classes, v)
		}
	default:
		if tiers.ID(class) >= tiers.NumTiers {
			return fmt.Errorf("%w: class %d", errRunRecordCorrupt, class)
		}
		d.last = rowStats{class: tiers.ID(class), valid: true}
		if h&columnOne == 0 {
			v := d.stats.class(old)
			d.last.count, d.last.bytes, d.last.old, d.last.oldBytes = v.Count, v.Bytes, v.Old, v.OldBytes
		} else {
			d.last.count, d.last.bytes = 1, d.stats.uvarint()
			if old {
				d.last.old, d.last.oldBytes = 1, d.stats.uvarint()
				d.last.count, d.last.bytes = 2, d.last.bytes+d.last.oldBytes
			}
		}
	}
	if h&columnClass != columnMask {
		row.Class, row.Count, row.TotalBytes, row.Old, row.OldBytes = d.last.class, d.last.count, d.last.bytes, d.last.old, d.last.oldBytes
	}
	if d.stats.short || d.stats.bad {
		return fmt.Errorf("%w: counts", errRunRecordCorrupt)
	}

	return nil
}
