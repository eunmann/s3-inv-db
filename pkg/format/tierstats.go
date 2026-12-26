package format

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"

	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// TierStatsReader reads per-prefix tier breakdowns. It derives what
// the layout doesn't store (see tierstats_write.go) from the prefix's
// core row, its totals and tier mask, and its noncurrent versions.
type TierStatsReader struct {
	manifest *tiers.Manifest
	core     *CoreStatsReader
	old      *oldReader // nil when nothing tells noncurrent versions apart
	// One of: nothing (a single class), dense, or multi + rows + offsets.
	dense   *slotFileReader
	multi   *slotFileReader
	rows    *rankedBitsReader
	offsets *ArrayReader
	// masks holds the masks of the prefixes of several classes when the
	// core tier field is a code (TierMaskCode).
	masks *ArrayReader
	// classes are the storage classes with data, in ID order.
	classes []tierClass
	// classOf is each slot's class, an index into classes; the first
	// current slots are the current objects'.
	classOf [maxTierSlots]uint8
	slots   int
	current int
	enc     TierMaskEncoding
}

// OpenTierStats opens the tier stats of the index in indexDir, whose
// core stats core is already open (the reader keeps using it). Returns
// an empty reader (no tiers) when the index has no tier data, so
// callers can dispatch on HasTierData rather than nil-checking.
func OpenTierStats(indexDir string, core *CoreStatsReader) (*TierStatsReader, error) {
	manifest, err := tiers.ReadManifest(indexDir)
	if err != nil {
		return nil, fmt.Errorf("read tier manifest: %w", err)
	}
	if manifest == nil || len(manifest.Tiers) == 0 {
		return &TierStatsReader{manifest: &tiers.Manifest{}}, nil
	}
	r := &TierStatsReader{manifest: manifest, core: core, slots: len(manifest.Tiers)}
	if r.classes, err = tierClasses(manifest.Tiers); err != nil {
		return nil, err
	}
	for i := range r.classes {
		c := &r.classes[i]
		if c.current >= 0 {
			r.classOf[c.current] = uint8(i)
			r.current++
		}
		if c.old >= 0 {
			r.classOf[c.old] = uint8(i)
		}
	}
	if err := r.open(filepath.Join(indexDir, TierStatsDir)); err != nil {
		return nil, errors.Join(err, r.Close())
	}

	return r, nil
}

// open opens the files in dir that the layout has.
func (r *TierStatsReader) open(dir string) error {
	var err error
	if r.current < r.slots {
		if r.old, err = openOld(dir, r.core.Count()); err != nil {
			return err
		}
	}
	if len(r.classes) == 1 {
		return nil
	}
	if _, err := os.Stat(filepath.Join(dir, TierDenseFile)); err != nil {
		if err := r.openMulti(dir); err != nil {
			return err
		}

		return r.checkTierField()
	}
	if r.dense, err = openSlotFile(filepath.Join(dir, TierDenseFile)); err != nil {
		return err
	}
	r.enc = TierMaskDerived
	if err := r.checkDense(); err != nil {
		return err
	}

	return r.checkTierField()
}

// tierClass is a storage class and the slots of its current objects and
// of its noncurrent versions, -1 where the index has none.
type tierClass struct {
	info         tiers.Info
	current, old int
}

// mask is the class's slots.
func (c *tierClass) mask() uint64 {
	var m uint64
	if c.current >= 0 {
		m |= 1 << c.current
	}
	if c.old >= 0 {
		m |= 1 << c.old
	}

	return m
}

// tierClasses pairs up the slots of each class, which are in ID order,
// current objects first.
func tierClasses(slots []tiers.Info) ([]tierClass, error) {
	var byID [tiers.NumTiers]tierClass
	last := -1
	for slot, info := range slots {
		if info.ID >= tiers.NumTiers {
			return nil, fmt.Errorf("%w: tier id %d", errTierStatsLayout, info.ID)
		}
		id := info.ID
		if info.Noncurrent {
			id = tiers.Noncurrent(id)
		}
		if int(id) <= last {
			return nil, fmt.Errorf("%w: tier id %d out of order", errTierStatsLayout, info.ID)
		}
		last = int(id)
		c := &byID[info.ID]
		if c.info.Name == "" {
			info.Noncurrent = false
			*c = tierClass{info: info, current: -1, old: -1}
		}
		if id.IsNoncurrent() {
			c.old = slot
		} else {
			c.current = slot
		}
	}
	var out []tierClass
	for _, c := range &byID {
		if c.info.Name != "" {
			out = append(out, c)
		}
	}

	return out, nil
}

func (r *TierStatsReader) checkDense() error {
	all := uint64(1)<<r.slots - 1
	wantRow := bits.OnesCount64(all&^derivedSlots(all, r.current)) * r.dense.width.slotBytes()
	if r.dense.count != r.core.Count() || r.dense.rowWidth != wantRow {
		return fmt.Errorf("%w: dense has %d rows of %d bytes, want %d of %d",
			errTierStatsLayout, r.dense.count, r.dense.rowWidth, r.core.Count(), wantRow)
	}

	return nil
}

// checkTierField checks that the core rows' tier field has the width
// the layout's encoding writes.
func (r *TierStatsReader) checkTierField() error {
	width := r.core.Stride().TierMask
	if (r.enc == TierMaskDerived && width != 0) || (r.enc == TierMaskCode && width != 1) {
		return fmt.Errorf("%w: a %d-byte core tier field for encoding %d", errTierStatsLayout, width, r.enc)
	}

	return nil
}

func (r *TierStatsReader) openMulti(dir string) error {
	var err error
	if r.slots >= tierCodeMinSlots {
		r.enc = TierMaskCode
		if r.masks, err = OpenArray(filepath.Join(dir, TierMultiMaskFile)); err != nil {
			return fmt.Errorf("open %s: %w", TierMultiMaskFile, err)
		}
	}
	if r.multi, err = openSlotFile(filepath.Join(dir, TierMultiFile)); err != nil {
		return err
	}
	if r.rows, err = openRankedBits(filepath.Join(dir, TierMultiRowsFile)); err != nil {
		return err
	}
	if r.offsets, err = OpenArray(filepath.Join(dir, TierMultiOffsetsFile)); err != nil {
		return fmt.Errorf("open %s: %w", TierMultiOffsetsFile, err)
	}
	if r.rows.n != r.core.Count() {
		return fmt.Errorf("%w: %s has %d rows, index has %d", errTierStatsLayout, TierMultiRowsFile, r.rows.n, r.core.Count())
	}
	multiRows := r.rows.rank(r.rows.n)
	if r.offsets.Count() != multiRows+1 {
		return fmt.Errorf("%w: %d offsets for %d multi-tier rows", errTierStatsLayout, r.offsets.Count(), multiRows)
	}
	if last := r.offsets.UnsafeGetU64(multiRows); last != r.multi.count {
		return fmt.Errorf("%w: offsets end at slot %d of %d", errTierStatsLayout, last, r.multi.count)
	}
	if r.masks != nil && r.masks.Count() != multiRows {
		return fmt.Errorf("%w: %d masks for %d multi-tier rows", errTierStatsLayout, r.masks.Count(), multiRows)
	}

	return nil
}

// TierBreakdown represents statistics for a single tier.
type TierBreakdown struct {
	TierName string
	// Bytes and ObjectCount are the tier's, old versions included.
	Bytes       uint64
	ObjectCount uint64
	// NoncurrentBytes and NoncurrentCount are its noncurrent versions,
	// 0 too when the inventory doesn't say which they are.
	NoncurrentBytes uint64
	NoncurrentCount uint64
	TierID          tiers.ID
}

// AppendNoncurrent appends the noncurrent part of each tier in src that
// has one to dst, as a breakdown of its own.
func AppendNoncurrent(dst, src []TierBreakdown) []TierBreakdown {
	for _, t := range src {
		if t.NoncurrentCount != 0 || t.NoncurrentBytes != 0 {
			t.ObjectCount, t.Bytes = t.NoncurrentCount, t.NoncurrentBytes
			dst = append(dst, t)
		}
	}

	return dst
}

// Breakdown returns the tier breakdown for the given preorder
// position, including only tiers with non-zero data.
func (r *TierStatsReader) Breakdown(pos uint64) []TierBreakdown {
	return r.appendBreakdown(nil, pos, true)
}

// AppendBreakdown appends Breakdown(pos) to dst and returns the
// extended slice, so a caller reading many positions can reuse one
// buffer instead of allocating per position.
func (r *TierStatsReader) AppendBreakdown(dst []TierBreakdown, pos uint64) []TierBreakdown {
	return r.appendBreakdown(dst, pos, true)
}

// BreakdownAll returns the tier breakdown for all present tiers
// at the given preorder position, including zeros.
func (r *TierStatsReader) BreakdownAll(pos uint64) []TierBreakdown {
	return r.appendBreakdown(nil, pos, false)
}

// appendBreakdown appends pos's tiers to dst. A nil dst gets one
// allocation of the exact size; the slots decode into arrays on the
// stack.
func (r *TierStatsReader) appendBreakdown(dst []TierBreakdown, pos uint64, nonZeroOnly bool) []TierBreakdown {
	if !r.HasTierData() {
		return dst
	}
	if pos >= r.core.Count() {
		if dst == nil {
			dst = make([]TierBreakdown, 0, len(r.classes))
		}

		return dst
	}
	if nonZeroOnly && r.old == nil && r.dense == nil {
		return r.appendCurrent(dst, pos)
	}
	// The smaller arrays do for an index without noncurrent versions.
	if r.slots <= int(tiers.NumTiers) {
		var counts, bytesArr [tiers.NumTiers]uint64
		mask := r.fill(pos, counts[:], bytesArr[:])

		return r.appendClasses(dst, mask, counts[:], bytesArr[:], nonZeroOnly)
	}
	var counts, bytesArr [maxTierSlots]uint64
	mask := r.fill(pos, counts[:], bytesArr[:])

	return r.appendClasses(dst, mask, counts[:], bytesArr[:], nonZeroOnly)
}

// appendClasses appends the classes of a row's slots to dst.
func (r *TierStatsReader) appendClasses(dst []TierBreakdown, mask uint64, counts, bytesArr []uint64, nonZeroOnly bool) []TierBreakdown {
	if dst == nil {
		n := len(r.classes)
		if nonZeroOnly {
			var held uint64
			for m := mask; m != 0; m &= m - 1 {
				held |= 1 << r.classOf[bits.TrailingZeros64(m)]
			}
			n = bits.OnesCount64(held)
		}
		dst = make([]TierBreakdown, 0, n)
	}
	if nonZeroOnly && r.old == nil {
		for ; mask != 0; mask &= mask - 1 {
			slot := bits.TrailingZeros64(mask)
			c := &r.classes[slot].info
			dst = append(dst, TierBreakdown{TierID: c.ID, TierName: c.Name, ObjectCount: counts[slot], Bytes: bytesArr[slot]})
		}

		return dst
	}
	for i := range r.classes {
		c := &r.classes[i]
		if nonZeroOnly && mask&c.mask() == 0 {
			continue
		}
		t := TierBreakdown{TierID: c.info.ID, TierName: c.info.Name}
		if c.current >= 0 {
			t.ObjectCount, t.Bytes = counts[c.current], bytesArr[c.current]
		}
		if c.old >= 0 {
			t.NoncurrentCount, t.NoncurrentBytes = counts[c.old], bytesArr[c.old]
			t.ObjectCount += t.NoncurrentCount
			t.Bytes += t.NoncurrentBytes
		}
		dst = append(dst, t)
	}

	return dst
}

// Noncurrent returns how many of pos's objects are noncurrent versions,
// and their bytes: 0 too when the inventory doesn't say which they are.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (r *TierStatsReader) Noncurrent(pos uint64) (uint64, uint64) {
	if r == nil || r.core == nil || pos >= r.core.Count() {
		return 0, 0
	}

	return r.old.totals(pos)
}

// groupTotals is what a prefix's slots sum to: its current objects, then
// its noncurrent versions.
type groupTotals struct{ count, bytes, old, oldBytes uint64 }

// group returns the totals of row pos's two groups.
func (r *TierStatsReader) group(pos uint64) groupTotals {
	count, bytes := r.core.UnsafeStats(pos)
	if r.old == nil {
		return groupTotals{count: count, bytes: bytes}
	}
	old, oldBytes := r.old.totals(pos)

	return groupTotals{count: count - old, bytes: bytes - oldBytes, old: old, oldBytes: oldBytes}
}

// take subtracts a stored slot of the group it is in.
func (g *groupTotals) take(old bool, count, bytes uint64) {
	if old {
		g.old -= count
		g.oldBytes -= bytes
	} else {
		g.count -= count
		g.bytes -= bytes
	}
}

// slotMask returns the tier mask of row pos of the multi layout, whose
// core row holds field, and if that has several slots the row's rank
// among those that do.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (r *TierStatsReader) slotMask(pos, field uint64) (uint64, uint64) {
	switch {
	case r.enc != TierMaskCode:
		if field&(field-1) == 0 {
			return field, 0
		}

		return field, r.rows.rank(pos)
	case field != tierCodeSeveral:
		return 1 << (field - 1), 0
	default:
		rank := r.rows.rank(pos)

		return r.masks.UnsafeGetU64(rank), rank
	}
}

// appendCurrent appends row pos's tiers to dst in an index of the multi
// layout without noncurrent versions, decoding each slot into its place:
// a page ranking a wide level's children by cost reads every one.
func (r *TierStatsReader) appendCurrent(dst []TierBreakdown, pos uint64) []TierBreakdown {
	var mask, rank uint64
	if field := r.core.UnsafeTierField(pos); field != 0 {
		mask, rank = r.slotMask(pos, field)
	}
	if dst == nil {
		dst = make([]TierBreakdown, 0, bits.OnesCount64(mask))
	}
	if mask == 0 {
		return dst
	}
	count, bytes := r.core.UnsafeStats(pos)
	if mask&(mask-1) != 0 {
		off := r.offsets.UnsafeGetU64(rank) * uint64(r.multi.width.slotBytes())
		for ; mask&(mask-1) != 0; mask &= mask - 1 {
			c, b := r.multi.slot(off)
			off += uint64(r.multi.width.slotBytes())
			count -= c
			bytes -= b
			info := &r.classes[bits.TrailingZeros64(mask)].info
			dst = append(dst, TierBreakdown{TierID: info.ID, TierName: info.Name, ObjectCount: c, Bytes: b})
		}
	}
	info := &r.classes[bits.TrailingZeros64(mask)].info

	return append(dst, TierBreakdown{TierID: info.ID, TierName: info.Name, ObjectCount: count, Bytes: bytes})
}

// fill decodes pos's per-slot stats and returns its tier mask.
func (r *TierStatsReader) fill(pos uint64, counts, bytesArr []uint64) uint64 {
	field := r.core.UnsafeTierField(pos)
	if field == 0 {
		return 0
	}
	if r.dense != nil {
		return r.fillDense(pos, counts, bytesArr)
	}
	mask, rank := r.slotMask(pos, field)
	g := r.group(pos)
	if mask&(mask-1) == 0 {
		return r.fillClass(&r.classes[r.classOf[bits.TrailingZeros64(mask)]], g, counts, bytesArr)
	}
	i := r.offsets.UnsafeGetU64(rank)
	derived := derivedSlots(mask, r.current)
	for stored := mask &^ derived; stored != 0; stored &= stored - 1 {
		slot := bits.TrailingZeros64(stored)
		c, b := r.multi.slot(i * uint64(r.multi.width.slotBytes()))
		counts[slot], bytesArr[slot] = c, b
		g.take(slot >= r.current, c, b)
		i++
	}
	r.fillDerived(derived, g, counts, bytesArr)

	return mask
}

// fillClass fills in the slots of a prefix whose only class is c, and
// returns its mask.
func (r *TierStatsReader) fillClass(c *tierClass, g groupTotals, counts, bytesArr []uint64) uint64 {
	var mask uint64
	if c.current >= 0 && g.count|g.bytes != 0 {
		counts[c.current], bytesArr[c.current] = g.count, g.bytes
		mask |= 1 << c.current
	}
	if c.old >= 0 && g.old|g.oldBytes != 0 {
		counts[c.old], bytesArr[c.old] = g.old, g.oldBytes
		mask |= 1 << c.old
	}

	return mask
}

// fillDerived gives the derived slots, at most one of each group, what
// the stored ones left of it.
func (r *TierStatsReader) fillDerived(derived uint64, g groupTotals, counts, bytesArr []uint64) {
	for ; derived != 0; derived &= derived - 1 {
		slot := bits.TrailingZeros64(derived)
		if slot < r.current {
			counts[slot], bytesArr[slot] = g.count, g.bytes
		} else {
			counts[slot], bytesArr[slot] = g.old, g.oldBytes
		}
	}
}

// fillDense decodes a dense row, whose mask is the slots holding data.
func (r *TierStatsReader) fillDense(pos uint64, counts, bytesArr []uint64) uint64 {
	g := r.group(pos)
	all := uint64(1)<<r.slots - 1
	derived := derivedSlots(all, r.current)
	off := pos * uint64(r.dense.rowWidth)
	var mask uint64
	for slot := range r.slots {
		if derived&(1<<slot) != 0 {
			continue
		}
		c, b := r.dense.slot(off)
		off += uint64(r.dense.width.slotBytes())
		counts[slot], bytesArr[slot] = c, b
		if c != 0 || b != 0 {
			mask |= 1 << slot
		}
		g.take(slot >= r.current, c, b)
	}
	r.fillDerived(derived, g, counts, bytesArr)
	for ; derived != 0; derived &= derived - 1 {
		if slot := bits.TrailingZeros64(derived); counts[slot] != 0 || bytesArr[slot] != 0 {
			mask |= 1 << slot
		}
	}

	return mask
}

// HasTierData reports whether any tier data is available.
func (r *TierStatsReader) HasTierData() bool {
	return r != nil && r.manifest != nil && len(r.manifest.Tiers) > 0 && !r.manifest.ClassesUnknown
}

// Close releases the mapped files. The core stats reader is the
// caller's to close.
func (r *TierStatsReader) Close() error {
	if r == nil {
		return nil
	}
	err := errors.Join(r.old.close(), r.dense.close(), r.multi.close(), r.rows.close(), r.offsets.Close(), r.masks.Close())
	r.old, r.dense, r.multi, r.rows, r.offsets, r.masks = nil, nil, nil, nil, nil, nil

	return err
}

// slotFileReader reads tier_dense.bin, tier_multi.bin or tier_old.bin.
type slotFileReader struct {
	mmap     *MmapFile
	count    uint64 // rows (dense) or slots (multi)
	rowWidth int
	width    tierSlotWidths
}

func openSlotFile(path string) (*slotFileReader, error) {
	name := filepath.Base(path)
	mmap, err := OpenMmap(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", name, err)
	}
	r, err := newSlotFileReader(mmap)
	if err != nil {
		mmap.Close()

		return nil, fmt.Errorf("%s: %w", name, err)
	}

	return r, nil
}

func newSlotFileReader(mmap *MmapFile) (*slotFileReader, error) {
	data := mmap.Data()
	if len(data) < tierSlotDataOff {
		return nil, ErrInvalidHeader
	}
	header, err := DecodeHeader(data[:HeaderSize])
	if err != nil {
		return nil, fmt.Errorf("decode header: %w", err)
	}
	if header.Magic != MagicNumber {
		return nil, ErrMagicMismatch
	}
	if header.Version != Version {
		return nil, ErrVersionMismatch
	}
	w := tierSlotWidths{
		count: data[HeaderSize] &^ descPatched, bytes: data[HeaderSize+1],
		patched: data[HeaderSize]&descPatched != 0,
	}
	if w.count < 1 || w.count > 8 || w.bytes < 1 || w.bytes > 8 {
		return nil, fmt.Errorf("%w: slot widths %d, %d", errTierStatsLayout, w.count, w.bytes)
	}
	want := int64(tierSlotDataOff) + int64(header.Count)*int64(header.Width) + coreStatsReadTailPad
	if int64(len(data)) < want {
		return nil, fmt.Errorf("%w: %d < %d", ErrFileTooSmall, len(data), want)
	}

	return &slotFileReader{mmap: mmap, count: header.Count, rowWidth: int(header.Width), width: w}, nil
}

// slot decodes the slot at byte offset off of the slot data.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (r *slotFileReader) slot(off uint64) (uint64, uint64) {
	data := r.mmap.Data()[tierSlotDataOff+off:]
	c := binary.LittleEndian.Uint64(data) & widthMask[r.width.count]
	b := binary.LittleEndian.Uint64(data[r.width.count:]) & widthMask[r.width.bytes]

	return c, b
}

func (r *slotFileReader) close() error {
	if r == nil {
		return nil
	}

	return r.mmap.Close()
}
