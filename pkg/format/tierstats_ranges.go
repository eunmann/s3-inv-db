package format

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"

	"golang.org/x/sys/cpu"
)

// TierStatsRanges writes the files a TierStatsWriter does, byte for
// byte, from ranges of rows several goroutines write at once
// (TierStatsRange). A row's dense slots go to its place; the slots,
// offset and mask of a row of several classes, and a row's noncurrent
// versions, go to the places the TierCounts of the rows before its range
// fix, which the range is given. The bit vectors, whose rank directories
// count across ranges, the old files' exceptions and the checks across
// ranges go in each range's part, which Merge takes in row order.
type TierStatsRanges struct {
	plan *TierStatsPlan
	dir  string // tier_stats
	// The layout's files, as in TierStatsWriter.
	dense, multi, offsets, masks *hashedFile
	rowBits                      *rankedBitsWriter
	denseWidth, multiWidth       tierSlotWidths
	offsetWidth                  uint8
	old                          *oldRanges // nil when nothing tells noncurrent versions apart
	// The rows merged, and their counts.
	rows   uint64
	counts TierCounts
}

// NewTierStatsRanges creates the tier files plan's layout needs in
// outDir at their final sizes, as NewTierStatsWriter does.
func NewTierStatsRanges(outDir string, plan *TierStatsPlan, sums *Checksums) (*TierStatsRanges, error) {
	dir := filepath.Join(outDir, TierStatsDir)
	w := &TierStatsRanges{plan: plan, dir: dir}
	if plan.classes == 1 && !plan.hasOld() {
		return w, nil
	}
	if err := os.MkdirAll(dir, DirPerm); err != nil {
		return nil, fmt.Errorf("create tier_stats dir: %w", err)
	}
	var err error
	if plan.hasOld() {
		if w.old, err = newOldRanges(dir, &plan.old, sums); err != nil {
			return nil, err
		}
	}
	if plan.classes == 1 {
		return w, nil
	}
	if plan.choose() == tierLayoutDense {
		w.denseWidth = plan.denseBits.widths()
		w.dense, err = createSlotRanges(filepath.Join(dir, TierDenseFile), plan.rows, plan.denseSlots()*w.denseWidth.slotBytes(), w.denseWidth, sums)
		if err != nil {
			return nil, errors.Join(err, w.Abort())
		}

		return w, nil
	}
	w.multiWidth, w.offsetWidth = plan.multiBits.widths(), byteWidthOf(plan.counts.Stored)
	if w.multi, err = createSlotRanges(filepath.Join(dir, TierMultiFile), plan.counts.Stored, w.multiWidth.slotBytes(), w.multiWidth, sums); err != nil {
		return nil, errors.Join(err, w.Abort())
	}
	if w.offsets, err = createArrayRanges(filepath.Join(dir, TierMultiOffsetsFile), plan.counts.Multi+1, w.offsetWidth, sums); err != nil {
		return nil, errors.Join(err, w.Abort())
	}
	if w.rowBits, err = newRankedBitsWriter(filepath.Join(dir, TierMultiRowsFile), sums); err != nil {
		return nil, errors.Join(err, w.Abort())
	}
	if plan.slots >= tierCodeMinSlots {
		if w.masks, err = createArrayRanges(filepath.Join(dir, TierMultiMaskFile), plan.counts.Multi, tierMultiMaskWidth(plan.slots), sums); err != nil {
			return nil, errors.Join(err, w.Abort())
		}
	}

	return w, nil
}

// createSlotRanges creates a tier_multi.bin, tier_dense.bin or
// tier_old.bin of count rows of rowWidth bytes at its final size.
func createSlotRanges(path string, count uint64, rowWidth int, width tierSlotWidths, sums *Checksums) (*hashedFile, error) {
	head := EncodeHeader(Header{Magic: MagicNumber, Version: Version, Count: count, Width: uint32(rowWidth)})
	size := tierSlotDataOff + int64(count)*int64(rowWidth) + coreStatsReadTailPad

	return createSizedFile(path, append(head, patchedWidth(width.count, width.patched), width.bytes), size, sums)
}

// createArrayRanges creates an array file of count values of width bytes,
// as narrowArrayWriter writes it, at its final size.
func createArrayRanges(path string, count uint64, width uint8, sums *Checksums) (*hashedFile, error) {
	head := EncodeHeader(Header{Magic: MagicNumber, Version: Version, Count: count, Width: uint32(width)})

	return createSizedFile(path, head, HeaderSize+int64(count)*int64(width)+arrayTailPad, sums)
}

// TierStatsPart is what a range leaves for Merge.
type TierStatsPart struct {
	// bits holds whether each row has several classes, from the range's
	// first row at bit 0, in the multi layout.
	bits []uint64
	old  oldPart
	// The range's first row and the counts of the rows before it, and how
	// many rows it wrote and their counts.
	first, rows    uint64
	before, counts TierCounts
}

// TierStatsRange writes ranges of tier rows, one goroutine's. Its
// buffers are rangeBufSize per file of the layout.
type TierStatsRange struct {
	w                            *TierStatsRanges
	part                         *TierStatsPart
	dense, multi, offsets, masks rangeBuf
	old                          rangeBuf
	// Every row moves old's end, beside the next goroutine's range.
	_ cpu.CacheLinePad
}

// NewRange returns a range writer for one goroutine.
func (w *TierStatsRanges) NewRange() *TierStatsRange {
	r := &TierStatsRange{w: w}
	for _, f := range []struct {
		f   *hashedFile
		buf *rangeBuf
	}{{w.dense, &r.dense}, {w.multi, &r.multi}, {w.offsets, &r.offsets}, {w.masks, &r.masks}} {
		if f.f != nil {
			*f.buf = newRangeBuf(f.f)
		}
	}
	if w.old != nil {
		r.old = newRangeBuf(w.old.slots)
	}

	return r
}

// Start begins a range at row, after rows of the counts before, which
// part describes.
func (r *TierStatsRange) Start(row uint64, before TierCounts, part *TierStatsPart) error {
	w := r.w
	if want := w.plan.counts; row > w.plan.rows || before.Multi > want.Multi || before.Stored > want.Stored || before.Old > want.Old {
		return fmt.Errorf("%w: range at row %d after %+v; planned %d and %+v",
			errTierPlanMismatch, row, before, w.plan.rows, want)
	}
	*part = TierStatsPart{bits: part.bits[:0], old: part.old.reset(), first: row, before: before}
	r.part = part
	var err error
	if w.old != nil {
		err = r.old.seek(tierSlotDataOff + int64(before.Old)*int64(w.old.width.slotBytes()))
	}
	switch {
	case w.dense != nil:
		err = errors.Join(err, r.dense.seek(tierSlotDataOff+int64(row)*int64(w.plan.denseSlots()*w.denseWidth.slotBytes())))
	case w.multi != nil:
		err = errors.Join(err,
			r.multi.seek(tierSlotDataOff+int64(before.Stored)*int64(w.multiWidth.slotBytes())),
			r.offsets.seek(HeaderSize+int64(before.Multi)*int64(w.offsetWidth)))
		if w.masks != nil {
			err = errors.Join(err, r.masks.seek(HeaderSize+int64(before.Multi)*int64(tierMultiMaskWidth(w.plan.slots))))
		}
	}

	return err
}

// AddSlots writes the range's next row's tier slots, as the plan's Add
// returned them, with the checks TierStatsWriter.AddSlots makes.
func (r *TierStatsRange) AddSlots(mask uint64, slots []uint64) error {
	w, p := r.w, r.part
	if p.first+p.rows == w.plan.rows {
		return fmt.Errorf("%w: more than %d rows", errTierPlanMismatch, w.plan.rows)
	}
	if mask>>w.plan.slots != 0 || len(slots) != 2*bits.OnesCount64(mask) {
		return fmt.Errorf("%w: mask %#x with %d values, of %d slots", errTierPlanMismatch, mask, len(slots), w.plan.slots)
	}
	if w.old != nil {
		if err := r.addOld(mask, slots); err != nil {
			return err
		}
	}
	var err error
	switch {
	case w.dense != nil:
		err = r.addDense(mask, slots)
	case w.multi != nil:
		err = r.addMulti(mask, slots)
	}
	p.rows++

	return err
}

// addOld writes a row's noncurrent versions, if it has any.
func (r *TierStatsRange) addOld(mask uint64, slots []uint64) error {
	w, p := r.w.old, r.part
	has := mask>>r.w.plan.current != 0
	p.old.rows = setBit(p.old.rows, p.rows, has)
	if !has {
		return nil
	}
	if p.before.Old+p.counts.Old == w.plan.rows {
		return fmt.Errorf("%w: more than %d rows with noncurrent versions", errTierPlanMismatch, w.plan.rows)
	}
	count, bytes := r.w.plan.oldTotals(mask, slots)
	c, b, exception := fitOld(w.width, w.patch != nil, count, bytes)
	if w.patch != nil {
		p.old.exceptions = setBit(p.old.exceptions, p.counts.Old, exception)
		if exception {
			p.old.vals = append(p.old.vals, count, bytes)
		}
	}
	dst, err := r.old.next(w.width.slotBytes())
	if err != nil {
		return err
	}
	p.counts.Old++

	return putSlot(dst, w.width, c, b)
}

// addDense writes every slot but the derived ones, zeros for those
// without data.
func (r *TierStatsRange) addDense(mask uint64, slots []uint64) error {
	plan, width := r.w.plan, r.w.denseWidth
	dst, err := r.dense.next(plan.denseSlots() * width.slotBytes())
	if err != nil {
		return err
	}
	stored := uint64(1)<<plan.slots - 1
	stored &^= derivedSlots(stored, plan.current)
	for slot := range plan.slots {
		var count, bytes uint64
		if mask&(1<<slot) != 0 {
			count, bytes, slots = slots[0], slots[1], slots[2:]
		}
		if stored&(1<<slot) == 0 {
			continue
		}
		if err := putSlot(dst, width, count, bytes); err != nil {
			return err
		}
		dst = dst[width.slotBytes():]
	}

	return nil
}

// addMulti writes the slots of a row of several classes but the derived
// ones, its offset and its mask.
func (r *TierStatsRange) addMulti(mask uint64, slots []uint64) error {
	w, p := r.w, r.part
	multi := w.plan.several(mask)
	p.bits = setBit(p.bits, p.rows, multi)
	if !multi {
		return nil
	}
	derived := derivedSlots(mask, w.plan.current)
	stored := uint64(bits.OnesCount64(mask &^ derived))
	if p.before.Multi+p.counts.Multi == w.plan.counts.Multi || p.before.Stored+p.counts.Stored+stored > w.plan.counts.Stored {
		return fmt.Errorf("%w: more than %d rows of several classes or %d slots", errTierPlanMismatch, w.plan.counts.Multi, w.plan.counts.Stored)
	}
	if err := putNarrow(&r.offsets, w.offsetWidth, p.before.Stored+p.counts.Stored); err != nil {
		return err
	}
	if w.masks != nil {
		if err := putNarrow(&r.masks, tierMultiMaskWidth(w.plan.slots), mask); err != nil {
			return err
		}
	}
	width := w.multiWidth
	dst, err := r.multi.next(int(stored) * width.slotBytes())
	if err != nil {
		return err
	}
	for k := 0; mask != 0; k, mask = k+2, mask&(mask-1) {
		if mask&-mask&derived != 0 {
			continue
		}
		if err := putSlot(dst, width, slots[k], slots[k+1]); err != nil {
			return err
		}
		dst = dst[width.slotBytes():]
	}
	p.counts.Multi++
	p.counts.Stored += stored

	return nil
}

// putSlot stores a slot's count then bytes at width into dst, which has
// 8 bytes of room past the slot.
func putSlot(dst []byte, width tierSlotWidths, count, bytes uint64) error {
	if count > widthMask[width.count] || bytes > widthMask[width.bytes] {
		return fmt.Errorf("%w: slot (%d, %d) wider than %d+%d bytes",
			errTierPlanMismatch, count, bytes, width.count, width.bytes)
	}
	binary.LittleEndian.PutUint64(dst, count)
	binary.LittleEndian.PutUint64(dst[width.count:], bytes)

	return nil
}

// putNarrow stores v, which fits width bytes, as b's next value.
func putNarrow(b *rangeBuf, width uint8, v uint64) error {
	dst, err := b.next(int(width))
	if err != nil {
		return err
	}
	binary.LittleEndian.PutUint64(dst, v)

	return nil
}

// Flush writes the slots still buffered.
func (r *TierStatsRange) Flush() error {
	return errors.Join(r.dense.flush(), r.multi.flush(), r.offsets.flush(), r.masks.flush(), r.old.flush())
}

// Merge takes the next range's part, in row order: it checks the range
// starts where the ones before end and appends its bits.
func (w *TierStatsRanges) Merge(p *TierStatsPart) error {
	if p.first != w.rows || (w.multi != nil && (p.before.Multi != w.counts.Multi || p.before.Stored != w.counts.Stored)) ||
		(w.old != nil && p.before.Old != w.counts.Old) {
		return fmt.Errorf("%w: tier range at row %d after %+v follows %d rows of %+v",
			errRangeOrder, p.first, p.before, w.rows, w.counts)
	}
	if w.rowBits != nil {
		if err := w.rowBits.addBits(p.bits, p.rows); err != nil {
			return err
		}
	}
	if w.old != nil {
		if err := w.old.merge(&p.old, p.rows, p.counts.Old); err != nil {
			return err
		}
	}
	w.rows += p.rows
	w.counts.Add(p.counts)

	return nil
}

// Close finishes the files once every row the plan counted is merged, as
// TierStatsWriter.Close does. On an error it leaves no tier file.
func (w *TierStatsRanges) Close() error {
	if want := w.plan.counts; w.rows != w.plan.rows || (w.multi != nil && (w.counts.Multi != want.Multi || w.counts.Stored != want.Stored)) ||
		(w.old != nil && w.counts.Old != want.Old) {
		return errors.Join(fmt.Errorf("%w: wrote %d rows of %+v, planned %d of %+v",
			errTierPlanMismatch, w.rows, w.counts, w.plan.rows, want), w.Abort())
	}
	if w.offsets != nil {
		last := binary.LittleEndian.AppendUint64(nil, w.counts.Stored)[:w.offsetWidth]
		if _, err := w.offsets.WriteAt(last, HeaderSize+int64(w.counts.Multi)*int64(w.offsetWidth)); err != nil {
			return errors.Join(fmt.Errorf("write %s: %w", TierMultiOffsetsFile, err), w.Abort())
		}
	}
	errs := []error{w.old.close()}
	w.old = nil
	for _, f := range []**hashedFile{&w.dense, &w.multi, &w.offsets, &w.masks} {
		if *f != nil {
			errs = append(errs, closeSized(*f))
			*f = nil
		}
	}
	if w.rowBits != nil {
		errs = append(errs, w.rowBits.close())
		w.rowBits = nil
	}
	if err := errors.Join(errs...); err != nil {
		return errors.Join(err, removeTierFiles(w.dir))
	}

	return nil
}

// Abort removes every file the writer started and has not finished.
// Idempotent.
func (w *TierStatsRanges) Abort() error {
	var errs []error
	for _, f := range []**hashedFile{&w.dense, &w.multi, &w.offsets, &w.masks} {
		errs = append(errs, abortSized(*f))
		*f = nil
	}
	if w.rowBits != nil {
		errs = append(errs, w.rowBits.abort())
		w.rowBits = nil
	}
	errs = append(errs, w.old.abort())
	w.old = nil

	return errors.Join(errs...)
}
