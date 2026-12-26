package format

import (
	"errors"
	"fmt"
	"path/filepath"
)

// The old files hold each prefix's noncurrent versions, all storage
// classes together, in an index that tells them apart:
//
//   - tier_old.rows: a ranked bit vector of the prefixes that have any;
//   - tier_old.bin: for each of those, a slot of their count and bytes,
//     at its rank.
//
// The slot widths are patched as a core row's are (core_patch.go): a slot
// that doesn't fit holds all ones in the field that doesn't, and
// tier_old_patch.bin and .rows its exact values.
const (
	TierOldFile          = "tier_old.bin"
	TierOldRowsFile      = "tier_old.rows"
	TierOldPatchFile     = "tier_old_patch.bin"
	TierOldPatchRowsFile = "tier_old_patch.rows"
)

const oldPatchFields = 2

//nolint:gochecknoglobals // immutable names
var oldPatchFiles = patchFiles{table: TierOldPatchFile, rows: TierOldPatchRowsFile, fields: oldPatchFields}

// oldPlan gathers what fixes the old files' widths.
type oldPlan struct {
	rows uint64
	// hist counts the slots by the widths their count and bytes need
	// (index 0 unused); all holds every one's bits.
	hist [9][9]uint64
	all  slotBits
}

func (p *oldPlan) add(count, bytes uint64) {
	p.rows++
	p.hist[fieldNeed(count)][fieldNeed(bytes)]++
	p.all.add(count, bytes)
}

// widths picks the slot widths that make the old files smallest, within
// the core patch's cap on exceptions, and how many they leave. The widths
// that hold every value leave none, and need no room for a sentinel.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (p *oldPlan) widths() (tierSlotWidths, uint64) {
	widest := p.all.widths()
	best, exceptions := widest, uint64(0)
	cost := p.rows * uint64(best.slotBytes())
	words := bitWords(p.rows)
	patch := 2*HeaderSize + 8*words + 8*((words+rankBlockWords-1)/rankBlockWords)
	for wc := widest.count; wc >= 1; wc-- {
		for wb := widest.bytes; wb >= 1; wb-- {
			w := tierSlotWidths{count: wc, bytes: wb}
			e := countBytesExceptions(&p.hist, wc, wb)
			if e == 0 || !patchFeasible(e, p.rows) {
				continue
			}
			if c := p.rows*uint64(w.slotBytes()) + patch + 8*oldPatchFields*e; c < cost {
				best, exceptions, cost = w, e, c
				best.patched = true
			}
		}
	}

	return best, exceptions
}

// fitOld is a slot as widths store it, and whether it is an exception.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func fitOld(w tierSlotWidths, patched bool, count, bytes uint64) (uint64, uint64, bool) {
	if !patched {
		return count, bytes, false
	}
	exception := false
	if count >= widthMask[w.count] && w.count < 8 {
		count, exception = widthMask[w.count], true
	}
	if bytes >= widthMask[w.bytes] && w.bytes < 8 {
		bytes, exception = widthMask[w.bytes], true
	}

	return count, bytes, exception
}

// oldWriter writes the old files, a prefix at a time in position order.
type oldWriter struct {
	plan  *oldPlan
	slots *slotFile
	rows  *rankedBitsWriter
	patch *patchWriter // nil without exceptions
	n     uint64
	// want is the exceptions planned.
	want uint64
}

func newOldWriter(dir string, plan *oldPlan, sums *Checksums) (*oldWriter, error) {
	width, exceptions := plan.widths()
	w := &oldWriter{plan: plan, want: exceptions}
	var err error
	if w.slots, err = createSlotFile(filepath.Join(dir, TierOldFile), plan.rows, width.slotBytes(), width, sums); err != nil {
		return nil, err
	}
	if w.rows, err = newRankedBitsWriter(filepath.Join(dir, TierOldRowsFile), sums); err != nil {
		return nil, errors.Join(err, w.abort())
	}
	if exceptions > 0 {
		if w.patch, err = newPatchWriter(dir, oldPatchFiles, sums); err != nil {
			return nil, errors.Join(err, w.abort())
		}
	}

	return w, nil
}

// add writes the next prefix's noncurrent versions.
func (w *oldWriter) add(count, bytes uint64) error {
	has := count|bytes != 0
	if err := w.rows.add(has); err != nil || !has {
		return err
	}
	c, b, exception := fitOld(w.slots.width, w.patch != nil, count, bytes)
	if w.patch != nil {
		if err := w.patch.add(exception, count, bytes); err != nil {
			return err
		}
	}
	w.n++

	return w.slots.put(c, b)
}

// close finishes the files; when it fails some may be left. Nil is a
// no-op.
func (w *oldWriter) close() error {
	if w == nil {
		return nil
	}
	if w.n != w.plan.rows || (w.patch != nil && w.patch.n != w.want) {
		return errors.Join(fmt.Errorf("%w: wrote %d rows with noncurrent versions, planned %d with %d exceptions",
			errTierPlanMismatch, w.n, w.plan.rows, w.want), w.abort())
	}
	err := errors.Join(w.slots.close(), w.rows.close())
	if w.patch != nil {
		err = errors.Join(err, w.patch.close())
	}

	return err
}

// abort removes every file the writer has not finished. Nil is a no-op.
func (w *oldWriter) abort() error {
	if w == nil {
		return nil
	}
	var errs []error
	if w.slots != nil {
		errs = append(errs, w.slots.abort())
	}
	if w.rows != nil {
		errs = append(errs, w.rows.abort())
	}
	if w.patch != nil {
		errs = append(errs, w.patch.abort())
	}
	w.slots, w.rows, w.patch = nil, nil, nil

	return errors.Join(errs...)
}

// oldRanges writes the old files for a TierStatsRanges.
type oldRanges struct {
	plan  *oldPlan
	slots *hashedFile
	width tierSlotWidths
	rows  *rankedBitsWriter
	patch *patchWriter // nil without exceptions
	want  uint64
}

// oldPart is what a range leaves of the old files for merge.
type oldPart struct {
	// rows holds whether each row has noncurrent versions; exceptions
	// whether each of those is a patch exception, and vals the exceptions'
	// counts and bytes.
	rows, exceptions, vals []uint64
}

// reset is an empty part with p's buffers.
func (p *oldPart) reset() oldPart {
	return oldPart{rows: p.rows[:0], exceptions: p.exceptions[:0], vals: p.vals[:0]}
}

func newOldRanges(dir string, plan *oldPlan, sums *Checksums) (*oldRanges, error) {
	w := &oldRanges{plan: plan}
	w.width, w.want = plan.widths()
	var err error
	if w.slots, err = createSlotRanges(filepath.Join(dir, TierOldFile), plan.rows, w.width.slotBytes(), w.width, sums); err != nil {
		return nil, err
	}
	if w.rows, err = newRankedBitsWriter(filepath.Join(dir, TierOldRowsFile), sums); err != nil {
		return nil, errors.Join(err, w.abort())
	}
	if w.want > 0 {
		if w.patch, err = newPatchWriter(dir, oldPatchFiles, sums); err != nil {
			return nil, errors.Join(err, w.abort())
		}
	}

	return w, nil
}

// merge appends the next range's part: rows rows, old of them with
// noncurrent versions.
func (w *oldRanges) merge(p *oldPart, rows, old uint64) error {
	if err := w.rows.addBits(p.rows, rows); err != nil || w.patch == nil {
		return err
	}

	return w.patch.addRange(p.exceptions, old, p.vals)
}

// close finishes the files; when it fails some may be left. Nil is a
// no-op.
func (w *oldRanges) close() error {
	if w == nil {
		return nil
	}
	if w.patch != nil && w.patch.n != w.want {
		return errors.Join(fmt.Errorf("%w: %d noncurrent slots patched, planned %d",
			errTierPlanMismatch, w.patch.n, w.want), w.abort())
	}
	err := errors.Join(closeSized(w.slots), w.rows.close())
	if w.patch != nil {
		err = errors.Join(err, w.patch.close())
	}

	return err
}

// abort removes every file the writer has not finished. Nil is a no-op.
func (w *oldRanges) abort() error {
	if w == nil {
		return nil
	}
	errs := []error{abortSized(w.slots)}
	if w.rows != nil {
		errs = append(errs, w.rows.abort())
	}
	if w.patch != nil {
		errs = append(errs, w.patch.abort())
	}
	w.slots, w.rows, w.patch = nil, nil, nil

	return errors.Join(errs...)
}

// oldReader reads the old files.
type oldReader struct {
	slots *slotFileReader
	rows  *rankedBitsReader
	patch *patchReader // nil without exceptions
}

// openOld opens the old files in dir of an index of rowCount rows.
func openOld(dir string, rowCount uint64) (*oldReader, error) {
	slots, err := openSlotFile(filepath.Join(dir, TierOldFile))
	if err != nil {
		return nil, err
	}
	r := &oldReader{slots: slots}
	if r.rows, err = openRankedBits(filepath.Join(dir, TierOldRowsFile)); err != nil {
		return nil, errors.Join(err, r.close())
	}
	if r.rows.n != rowCount {
		return nil, errors.Join(fmt.Errorf("%w: %s has %d rows, index has %d", errTierStatsLayout, TierOldRowsFile, r.rows.n, rowCount), r.close())
	}
	if marked := r.rows.rank(rowCount); slots.count != marked || slots.rowWidth != slots.width.slotBytes() {
		return nil, errors.Join(fmt.Errorf("%w: %s has %d slots of %d bytes for %d marked rows",
			errTierStatsLayout, TierOldFile, slots.count, slots.rowWidth, marked), r.close())
	}
	if slots.width.patched {
		if r.patch, err = openPatch(dir, oldPatchFiles, slots.count); err != nil {
			return nil, errors.Join(err, r.close())
		}
	}

	return r, nil
}

// totals returns how many of row pos's objects are noncurrent versions,
// and their bytes. Nil has none. No bounds check.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (r *oldReader) totals(pos uint64) (uint64, uint64) {
	if r == nil || !r.rows.get(pos) {
		return 0, 0
	}
	i := r.rows.rank(pos)
	w := r.slots.width
	count, bytes := r.slots.slot(i * uint64(w.slotBytes()))
	if r.patch != nil && (w.count < 8 && count == widthMask[w.count] || w.bytes < 8 && bytes == widthMask[w.bytes]) {
		return r.patch.value(i, patchCount), r.patch.value(i, patchBytes)
	}

	return count, bytes
}

func (r *oldReader) close() error {
	if r == nil {
		return nil
	}

	return errors.Join(r.slots.close(), r.rows.close(), r.patch.close())
}
