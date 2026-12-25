package format

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"slices"

	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// Tier stats store only what a prefix's core row doesn't already give.
// The core row carries the prefix's totals and its tier mask (the tier
// slots holding data). A prefix's noncurrent versions, all classes
// together, are in the old files (tier_old.go), so its current objects'
// totals are known too, and the slots of each of the two groups, current
// and noncurrent, sum to the group's totals. So a prefix with one storage
// class needs nothing more, whatever versions it holds, and in a prefix
// with several, the last slot of each group is its totals minus the
// others. The builder picks the smaller of two layouts for the rest, from
// exact sizes computed over the whole index:
//
//   - multi (tier_multi.bin + .rows + .off.u64): for every prefix with
//     two or more classes, the slots in its mask except the highest of
//     each group, in slot order. A bit vector marks those prefixes; its
//     rank locates a prefix's run of slots through the offsets array.
//   - dense (tier_dense.bin): every prefix stores every slot but the last
//     of each group, zeros included.
//
// An index with one class writes neither. Each stored slot is a count
// then bytes, little-endian, at the widths the layout's largest stored
// values need, recorded in a 2-byte descriptor.
//
// The core row's tier field follows from the layout (TierMaskEncoding):
// the dense layout gives the mask itself, so the field is empty; the
// multi layout stores the mask (CoreMask), or past 8 slots, where the
// mask takes several bytes, a 1-byte code with the masks of the prefixes
// of several classes in tier_multi.mask.
const (
	TierMultiFile        = "tier_multi.bin"
	TierMultiRowsFile    = "tier_multi.rows"
	TierMultiOffsetsFile = "tier_multi.off.u64"
	TierMultiMaskFile    = "tier_multi.mask"
	TierDenseFile        = "tier_dense.bin"
)

// TierMaskEncoding is how a core row's tier field holds the prefix's
// tier mask.
type TierMaskEncoding uint8

const (
	// TierMaskPlain stores the mask: bit i is slot i holding data.
	TierMaskPlain TierMaskEncoding = iota
	// TierMaskDerived stores nothing: the dense layout's slots give it.
	TierMaskDerived
	// TierMaskCode stores one byte: 0 for no data, slot+1 for a mask of
	// one slot, tierCodeSeveral for two or more, whose mask is at the
	// prefix's rank in tier_multi.mask.
	TierMaskCode
)

// tierCodeSeveral is the TierMaskCode value of a prefix of several classes.
const tierCodeSeveral = 0xFF

// tierCodeMinSlots is the fewest slots that take TierMaskCode: below it
// the plain mask fits one byte.
const tierCodeMinSlots = 9

// tierMultiMaskWidth is a tier_multi.mask entry's width with the given
// tier slots.
func tierMultiMaskWidth(slots int) uint8 { return byteWidthOf(1<<slots - 1) }

// tierSlotDescBytes is the slot-width descriptor after the Header of
// tier_multi.bin and tier_dense.bin: the count width, then the bytes
// width.
const tierSlotDescBytes = 2

// tierSlotDataOff is where slot data starts in those files.
const tierSlotDataOff = HeaderSize + tierSlotDescBytes

// maxTierSlots is the most tier slots a mask can describe.
const maxTierSlots = int(tiers.NumSlots)

// Fails to compile (constant overflow) once there are more tiers than a
// uint64 mask has bits, or than a run record's.
const _ = 63 - uint8(tiers.NumSlots)

// wordBits is the bits in one bit-vector word.
const wordBits = 64

// bitWords is the uint64 words a bit vector of n bits takes.
func bitWords(n uint64) uint64 { return (n + wordBits - 1) / wordBits }

// Sentinel errors.
var (
	errTierStatsLayout = errors.New("tier stats layout invalid")
	errNoTiersDeclared = errors.New("tier stats writer requires at least one present tier")
	errTierSumMismatch = errors.New("prefix tier stats don't sum to its totals")
)

// ErrUndeclaredTierData is returned for a prefix with data in a tier
// outside the declared present set: those counts would be lost.
var ErrUndeclaredTierData = errors.New("prefix has data for a tier absent from the declared present set")

// tierSlotWidths is the byte width of a stored slot's count and bytes.
type tierSlotWidths struct {
	count, bytes uint8
	// patched is set when patch files hold the exact values of slots
	// with a sentinel.
	patched bool
}

func (w tierSlotWidths) slotBytes() int { return int(w.count) + int(w.bytes) }

// slotBits is the bitwise OR of every stored slot's count and of its
// bytes: a value's byte width depends only on its highest set bit, so
// the OR's width is the widest value's. One OR per slot replaced a
// width computation per slot that was half of Add's time.
type slotBits struct{ count, bytes uint64 }

func (b *slotBits) add(count, bytes uint64) {
	b.count |= count
	b.bytes |= bytes
}

// widths are the byte widths that hold every value added, at least one
// byte each, even when every value is zero (or nothing was added).
func (b *slotBits) widths() tierSlotWidths {
	return tierSlotWidths{count: byteWidthOf(b.count), bytes: byteWidthOf(b.bytes)}
}

// tierLayout names a stored layout.
type tierLayout int

const (
	tierLayoutAuto tierLayout = iota
	tierLayoutDense
	tierLayoutMulti
)

// TierStatsPlan gathers, from every prefix's tier stats in any order,
// what fixes the tier layout before a row is written: the row and slot
// counts and the widest stored values of each layout, and the largest
// mask. Each is a sum, an OR or a max, so the order rows arrive in
// doesn't change it.
type TierStatsPlan struct {
	// slotByTier maps a tier ID to its slot, or -1 when the tier is
	// absent from the declared present set.
	slotByTier [tiers.NumSlots]int
	// The present slots: slots in all, of them current ones first, of
	// classes storage classes. classSlots is each slot's class's slots.
	slots, current, classes int
	classSlots              [tiers.NumSlots]uint64
	rows                    uint64
	// counts are the rows of several classes, the slots the multi layout
	// stores for them and the rows with noncurrent versions.
	counts    TierCounts
	multiBits slotBits
	denseBits slotBits
	old       oldPlan
	maxMask   uint64
	// force overrides the size-based choice; tests only.
	force tierLayout
}

// NewTierStatsPlan starts a plan for the given present tiers (the tiers
// with data anywhere in the index), which become tier slots in tier-ID
// order: every class's current objects, then the noncurrent versions
// (tiers.Noncurrent).
func NewTierStatsPlan(present []tiers.ID) (*TierStatsPlan, error) {
	if len(present) == 0 {
		return nil, errNoTiersDeclared
	}
	sorted := slices.Compact(slices.Sorted(slices.Values(present)))
	if len(sorted) > maxTierSlots {
		return nil, fmt.Errorf("%w: %d tiers", errTierStatsLayout, len(sorted))
	}
	for _, id := range sorted {
		if id >= tiers.NumSlots {
			return nil, fmt.Errorf("%w: tier id %d out of range", errTierStatsLayout, id)
		}
	}
	p := &TierStatsPlan{slots: len(sorted)}
	for tid := range p.slotByTier {
		p.slotByTier[tid] = slices.Index(sorted, tiers.ID(tid))
	}
	for class := range tiers.NumTiers {
		var mask uint64
		for _, id := range []tiers.ID{class, tiers.Noncurrent(class)} {
			if slot := p.slotByTier[id]; slot >= 0 {
				mask |= 1 << slot
			}
		}
		if mask == 0 {
			continue
		}
		p.classes++
		if p.slotByTier[class] >= 0 {
			p.current++
		}
		for m := mask; m != 0; m &= m - 1 {
			p.classSlots[bits.TrailingZeros64(m)] = mask
		}
	}

	return p, nil
}

// hasOld reports whether the index tells noncurrent versions apart.
func (p *TierStatsPlan) hasOld() bool { return p.current < p.slots }

// several reports whether mask holds slots of two or more classes.
func (p *TierStatsPlan) several(mask uint64) bool {
	return mask != 0 && mask&^p.classSlots[bits.TrailingZeros64(mask)] != 0
}

// CoreMask is mask as the core row's tier field encodes it: for a prefix
// of one class, that class's first slot, since the old files tell its
// noncurrent versions apart.
func (p *TierStatsPlan) CoreMask(mask uint64) uint64 {
	if mask == 0 || p.several(mask) {
		return mask
	}
	first := p.classSlots[bits.TrailingZeros64(mask)]

	return first & -first
}

// derivedSlots is the highest slot of mask among the first current ones,
// and the highest among the rest: the ones no layout stores.
func derivedSlots(mask uint64, current int) uint64 {
	low := mask & (1<<current - 1)

	return topBit(low) | topBit(mask&^low)
}

// topBit is v's highest set bit alone, 0 for 0.
func topBit(v uint64) uint64 {
	if v == 0 {
		return 0
	}

	return 1 << (bits.Len64(v) - 1)
}

// TierCounts are what places rows in the tier files: how many of the rows
// before one hold several classes, how many slots the multi layout stores
// for those, and how many hold noncurrent versions.
type TierCounts struct{ Multi, Stored, Old uint64 }

// Add adds the counts of o.
func (c *TierCounts) Add(o TierCounts) {
	c.Multi += o.Multi
	c.Stored += o.Stored
	c.Old += o.Old
}

// Tally adds a row with the given mask to c.
func (p *TierStatsPlan) Tally(c *TierCounts, mask uint64) {
	if mask>>p.current != 0 {
		c.Old++
	}
	if p.several(mask) {
		c.Multi++
		c.Stored += uint64(bits.OnesCount64(mask &^ derivedSlots(mask, p.current)))
	}
}

// A prefix's tier slots are its tier mask and, for each slot in the
// mask from the lowest, the tier's count then its bytes: the plan
// returns them (Add) and the writer takes them (AddSlots), so the
// writer never maps tiers to slots again.

// Add records what the next prefix holds in each class, ascending, and
// returns its tier mask, with its slots' values appended to slots. It
// fails when a tier outside the declared set has data or when the
// classes don't sum to the prefix's totals (a derived tier would be
// wrong).
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (p *TierStatsPlan) Add(classes []tiers.ClassStats, totalCount, totalBytes uint64, slots []uint64) (uint64, []uint64, error) {
	start := len(slots)
	var mask uint64
	var sum tierSum
	anyOld := false
	for i := range classes {
		c := &classes[i]
		if c.Old > c.Count || c.OldBytes > c.Bytes {
			return 0, slots[:start], fmt.Errorf("%w: tier %d has more noncurrent versions than objects", errTierSumMismatch, c.Class)
		}
		sum.add(c.Count, c.Bytes)
		sum.old += c.Old
		sum.oldBytes += c.OldBytes
		anyOld = anyOld || c.Old|c.OldBytes != 0
		if c.Count == c.Old && c.Bytes == c.OldBytes {
			continue
		}
		slot := p.slotByTier[c.Class]
		if slot < 0 {
			return 0, slots[:start], fmt.Errorf("%w: tier %d", ErrUndeclaredTierData, c.Class)
		}
		mask |= 1 << slot
		slots = append(slots, c.Count-c.Old, c.Bytes-c.OldBytes)
	}
	for i := 0; anyOld && i < len(classes); i++ {
		c := &classes[i]
		if c.Old|c.OldBytes == 0 {
			continue
		}
		slot := p.slotByTier[tiers.Noncurrent(c.Class)]
		if slot < 0 {
			return 0, slots[:start], fmt.Errorf("%w: tier %d", ErrUndeclaredTierData, tiers.Noncurrent(c.Class))
		}
		mask |= 1 << slot
		slots = append(slots, c.Old, c.OldBytes)
	}
	if sum.carry != 0 || sum.count != totalCount || sum.bytes != totalBytes {
		return 0, slots[:start], fmt.Errorf("%w: tiers %d objects / %d bytes, totals %d / %d",
			errTierSumMismatch, sum.count, sum.bytes, totalCount, totalBytes)
	}
	p.rows++
	if anyOld {
		p.old.add(sum.old, sum.oldBytes)
	}
	if p.classes == 1 {
		p.Tally(&p.counts, mask)

		return mask, slots, nil
	}
	p.addStored(mask, slots[start:])

	return mask, slots, nil
}

// addStored records what each layout stores of a row: a slot without
// data adds nothing to the widths.
func (p *TierStatsPlan) addStored(mask uint64, vals []uint64) {
	p.Tally(&p.counts, mask)
	p.maxMask = max(p.maxMask, p.CoreMask(mask))
	multi := uint64(0)
	if p.several(mask) {
		multi = mask &^ derivedSlots(mask, p.current)
	}
	dense := mask &^ derivedSlots(1<<p.slots-1, p.current)
	for k := 0; mask != 0; k, mask = k+2, mask&(mask-1) {
		bit := mask & -mask
		if multi&bit != 0 {
			p.multiBits.add(vals[k], vals[k+1])
		}
		if dense&bit != 0 {
			p.denseBits.add(vals[k], vals[k+1])
		}
	}
}

// tierSum adds up a prefix's tiers; carry is non-zero once a sum
// overflowed. The noncurrent sums are at most the others.
type tierSum struct{ count, bytes, old, oldBytes, carry uint64 }

func (s *tierSum) add(count, bytes uint64) {
	var cc, cb uint64
	s.count, cc = bits.Add64(s.count, count, 0)
	s.bytes, cb = bits.Add64(s.bytes, bytes, 0)
	s.carry |= cc | cb
}

// choose returns the layout whose files and core tier fields together
// are smaller; dense on a tie (no indirection).
func (p *TierStatsPlan) choose() tierLayout {
	if p.force != tierLayoutAuto {
		return p.force
	}
	if p.denseSize() <= p.multiSize()+p.multiMaskSize() {
		return tierLayoutDense
	}

	return tierLayoutMulti
}

// MaskEncoding returns how the core rows' tier field encodes the mask
// for the layout the plan picks. Call it after the last Add.
func (p *TierStatsPlan) MaskEncoding() TierMaskEncoding {
	switch {
	case p.classes <= 1:
		return TierMaskPlain
	case p.choose() == tierLayoutDense:
		return TierMaskDerived
	case p.slots >= tierCodeMinSlots:
		return TierMaskCode
	default:
		return TierMaskPlain
	}
}

// multiMaskSize is what the multi layout's masks cost: every core row's
// tier field, plus tier_multi.mask when the field is a code.
func (p *TierStatsPlan) multiMaskSize() uint64 {
	if p.slots < tierCodeMinSlots {
		return p.rows * uint64(tierMaskWidth(p.maxMask))
	}

	return p.rows + uint64(HeaderSize) + p.counts.Multi*uint64(tierMultiMaskWidth(p.slots)) + arrayTailPad
}

// multiSize and denseSize are the exact on-disk sizes of each layout,
// without the old files, which both have.
func (p *TierStatsPlan) multiSize() uint64 {
	slotsFile := uint64(tierSlotDataOff) + p.counts.Stored*uint64(p.multiBits.widths().slotBytes()) + coreStatsReadTailPad
	words := bitWords(p.rows)
	rowsFile := uint64(HeaderSize) + 8*words + 8*((words+rankBlockWords-1)/rankBlockWords)
	offsetsFile := uint64(HeaderSize) + (p.counts.Multi+1)*uint64(byteWidthOf(p.counts.Stored)) + arrayTailPad

	return slotsFile + rowsFile + offsetsFile
}

// denseSlots is the slots a dense row stores.
func (p *TierStatsPlan) denseSlots() int {
	return p.slots - bits.OnesCount64(derivedSlots(1<<p.slots-1, p.current))
}

func (p *TierStatsPlan) denseSize() uint64 {
	return uint64(tierSlotDataOff) + p.rows*uint64(p.denseSlots())*uint64(p.denseBits.widths().slotBytes()) + coreStatsReadTailPad
}

// errTierPlanMismatch means the rows written differ from the rows the
// plan was made from.
var errTierPlanMismatch = errors.New("tier stats rows differ from their plan")

// TierStatsWriter writes the tier files in the layout its plan picks,
// one prefix at a time in position order, straight to their final
// form: every count and width their headers hold is in the plan.
type TierStatsWriter struct {
	plan *TierStatsPlan
	dir  string // tier_stats
	rows uint64
	// The layout's files: dense, or the multi layout's four (masks only
	// past 8 slots). All nil with one class.
	dense   *slotFile
	multi   *slotFile
	offsets *narrowArrayWriter
	rowBits *rankedBitsWriter
	masks   *narrowArrayWriter
	stored  uint64
	old     *oldWriter // nil when nothing tells noncurrent versions apart
}

// NewTierStatsWriter creates the tier files plan's layout needs in
// outDir, recording their checksums in sums. With one class it creates
// only the old files, and those only for an index that has any.
func NewTierStatsWriter(outDir string, plan *TierStatsPlan, sums *Checksums) (*TierStatsWriter, error) {
	dir := filepath.Join(outDir, TierStatsDir)
	w := &TierStatsWriter{plan: plan, dir: dir}
	if plan.classes == 1 && !plan.hasOld() {
		return w, nil
	}
	if err := os.MkdirAll(dir, DirPerm); err != nil {
		return nil, fmt.Errorf("create tier_stats dir: %w", err)
	}
	var err error
	if plan.hasOld() {
		if w.old, err = newOldWriter(dir, &plan.old, sums); err != nil {
			return nil, err
		}
	}
	if plan.classes == 1 {
		return w, nil
	}
	if plan.choose() == tierLayoutDense {
		width := plan.denseBits.widths()
		if w.dense, err = createSlotFile(filepath.Join(dir, TierDenseFile), plan.rows, plan.denseSlots()*width.slotBytes(), width, sums); err != nil {
			return nil, errors.Join(err, w.Abort())
		}

		return w, nil
	}
	width := plan.multiBits.widths()
	if w.multi, err = createSlotFile(filepath.Join(dir, TierMultiFile), plan.counts.Stored, width.slotBytes(), width, sums); err != nil {
		return nil, errors.Join(err, w.Abort())
	}
	if w.offsets, err = newNarrowArrayWriter(filepath.Join(dir, TierMultiOffsetsFile), byteWidthOf(plan.counts.Stored), sums); err != nil {
		return nil, errors.Join(err, w.Abort())
	}
	if w.rowBits, err = newRankedBitsWriter(filepath.Join(dir, TierMultiRowsFile), sums); err != nil {
		return nil, errors.Join(err, w.Abort())
	}
	if plan.slots >= tierCodeMinSlots {
		if w.masks, err = newNarrowArrayWriter(filepath.Join(dir, TierMultiMaskFile), tierMultiMaskWidth(plan.slots), sums); err != nil {
			return nil, errors.Join(err, w.Abort())
		}
	}

	return w, nil
}

// AddSlots writes the next prefix's tier slots, as the plan's Add
// returned them. The plan has checked them.
func (w *TierStatsWriter) AddSlots(mask uint64, slots []uint64) error {
	if w.rows == w.plan.rows {
		return fmt.Errorf("%w: more than %d rows", errTierPlanMismatch, w.plan.rows)
	}
	if mask>>w.plan.slots != 0 || len(slots) != 2*bits.OnesCount64(mask) {
		return fmt.Errorf("%w: mask %#x with %d values, of %d slots", errTierPlanMismatch, mask, len(slots), w.plan.slots)
	}
	w.rows++
	if w.old != nil {
		if err := w.old.add(w.plan.oldTotals(mask, slots)); err != nil {
			return err
		}
	}
	switch {
	case w.dense != nil:
		return w.addDense(mask, slots)
	case w.multi != nil:
		return w.addMulti(mask, slots)
	}

	return nil
}

// oldTotals sums the slots of noncurrent versions, whose values slots
// holds last.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (p *TierStatsPlan) oldTotals(mask uint64, slots []uint64) (uint64, uint64) {
	var count, bytes uint64
	for k := 2 * bits.OnesCount64(mask&(1<<p.current-1)); k < len(slots); k += 2 {
		count += slots[k]
		bytes += slots[k+1]
	}

	return count, bytes
}

// addDense writes every slot but the derived ones, zeros for those
// without data.
func (w *TierStatsWriter) addDense(mask uint64, slots []uint64) error {
	stored := uint64(1)<<w.plan.slots - 1
	stored &^= derivedSlots(stored, w.plan.current)
	for slot := range w.plan.slots {
		var count, bytes uint64
		if mask&(1<<slot) != 0 {
			count, bytes, slots = slots[0], slots[1], slots[2:]
		}
		if stored&(1<<slot) == 0 {
			continue
		}
		if err := w.dense.put(count, bytes); err != nil {
			return err
		}
	}

	return nil
}

// addMulti writes the slots of a prefix of several classes but the
// derived ones.
func (w *TierStatsWriter) addMulti(mask uint64, slots []uint64) error {
	multi := w.plan.several(mask)
	if err := w.rowBits.add(multi); err != nil {
		return err
	}
	if !multi {
		return nil
	}
	if err := w.offsets.put(w.stored); err != nil {
		return err
	}
	if w.masks != nil {
		if err := w.masks.put(mask); err != nil {
			return err
		}
	}
	derived := derivedSlots(mask, w.plan.current)
	for k := 0; mask != 0; k, mask = k+2, mask&(mask-1) {
		if mask&-mask&derived != 0 {
			continue
		}
		if err := w.multi.put(slots[k], slots[k+1]); err != nil {
			return err
		}
		w.stored++
	}

	return nil
}

// Close finishes the files once every row the plan counted is written.
// On an error it leaves no tier file.
func (w *TierStatsWriter) Close() error {
	if w.rows != w.plan.rows || (w.multi != nil && w.stored != w.plan.counts.Stored) {
		return errors.Join(fmt.Errorf("%w: wrote %d rows and %d slots, planned %d and %d",
			errTierPlanMismatch, w.rows, w.stored, w.plan.rows, w.plan.counts.Stored), w.Abort())
	}
	if w.offsets != nil {
		if err := w.offsets.put(w.stored); err != nil {
			return errors.Join(err, w.Abort())
		}
	}
	errs := []error{w.old.close()}
	if w.dense != nil {
		errs = append(errs, w.dense.close())
	}
	if w.multi != nil {
		errs = append(errs, w.multi.close(), w.offsets.close(), w.rowBits.close(), w.masks.close())
	}
	w.dense, w.multi, w.offsets, w.rowBits, w.masks, w.old = nil, nil, nil, nil, nil, nil
	if err := errors.Join(errs...); err != nil {
		return errors.Join(err, removeTierFiles(w.dir))
	}

	return nil
}

// removeTierFiles removes whichever tier files dir holds.
func removeTierFiles(dir string) error {
	names := []string{
		TierDenseFile, TierMultiFile, TierMultiRowsFile, TierMultiOffsetsFile, TierMultiMaskFile,
		TierOldFile, TierOldRowsFile, TierOldPatchFile, TierOldPatchRowsFile,
	}
	errs := make([]error, len(names))
	for i, name := range names {
		errs[i] = removeIfErr(filepath.Join(dir, name))
	}

	return errors.Join(errs...)
}

// Abort removes every file the writer started. Idempotent.
func (w *TierStatsWriter) Abort() error {
	var errs []error
	if w.dense != nil {
		errs = append(errs, w.dense.abort())
	}
	if w.multi != nil {
		errs = append(errs, w.multi.abort())
	}
	if w.rowBits != nil {
		errs = append(errs, w.rowBits.abort())
	}
	errs = append(errs, w.offsets.abort(), w.masks.abort(), w.old.abort())
	w.dense, w.multi, w.offsets, w.rowBits, w.masks, w.old = nil, nil, nil, nil, nil, nil

	return errors.Join(errs...)
}

// slotFile writes a tier_multi.bin, tier_dense.bin or tier_old.bin:
// Header, slot-width descriptor, slots, tail pad.
type slotFile struct {
	path  string
	f     *hashedFile
	bw    *bufio.Writer
	width tierSlotWidths
}

func createSlotFile(path string, count uint64, rowWidth int, width tierSlotWidths, sums *Checksums) (*slotFile, error) {
	f, err := createHashedFile(path, sums)
	if err != nil {
		return nil, err
	}
	s := &slotFile{path: path, f: f, bw: bufio.NewWriterSize(f, writeBufSize), width: width}
	head := EncodeHeader(Header{Magic: MagicNumber, Version: Version, Count: count, Width: uint32(rowWidth)})
	head = append(head, patchedWidth(width.count, width.patched), width.bytes)
	if _, err := s.bw.Write(head); err != nil {
		return nil, errors.Join(fmt.Errorf("write %s header: %w", filepath.Base(path), err), s.abort())
	}

	return s, nil
}

func (s *slotFile) put(count, bytes uint64) error {
	if count > widthMask[s.width.count] || bytes > widthMask[s.width.bytes] {
		return fmt.Errorf("%w: slot (%d, %d) wider than %d+%d bytes",
			errTierPlanMismatch, count, bytes, s.width.count, s.width.bytes)
	}
	// Each field goes in as a whole word, cut back to its width.
	b := binary.LittleEndian.AppendUint64(s.bw.AvailableBuffer(), count)[:s.width.count]
	b = binary.LittleEndian.AppendUint64(b, bytes)[:int(s.width.count)+int(s.width.bytes)]
	if _, err := s.bw.Write(b); err != nil {
		return fmt.Errorf("write slot: %w", err)
	}

	return nil
}

func (s *slotFile) close() error {
	var pad [coreStatsReadTailPad]byte
	if _, err := s.bw.Write(pad[:]); err != nil {
		return errors.Join(fmt.Errorf("write tail pad: %w", err), s.abort())
	}
	if err := s.bw.Flush(); err != nil {
		return errors.Join(fmt.Errorf("flush %s: %w", filepath.Base(s.path), err), s.abort())
	}
	s.f.startWriteback()
	if err := s.f.Close(); err != nil {
		return errors.Join(fmt.Errorf("close %s: %w", filepath.Base(s.path), err), removeIfErr(s.path))
	}

	return nil
}

func (s *slotFile) abort() error {
	return errors.Join(s.f.Close(), removeIfErr(s.path))
}

// narrowArrayWriter writes an array file of unsigned values at a fixed
// width of 1..8 bytes, with the tail pad readers need.
type narrowArrayWriter struct {
	path  string
	f     *hashedFile
	bw    *bufio.Writer
	count uint64
	width uint8
	buf   [8]byte
}

func newNarrowArrayWriter(path string, width uint8, sums *Checksums) (*narrowArrayWriter, error) {
	f, err := createHashedFile(path, sums)
	if err != nil {
		return nil, err
	}
	w := &narrowArrayWriter{path: path, f: f, bw: bufio.NewWriterSize(f, writeBufSize), width: width}
	// The values start after the header, which close writes with the count.
	if err := f.seek(HeaderSize); err != nil {
		return nil, errors.Join(fmt.Errorf("skip %s header: %w", filepath.Base(path), err), w.abort())
	}

	return w, nil
}

func (w *narrowArrayWriter) put(v uint64) error {
	binary.LittleEndian.PutUint64(w.buf[:], v)
	if _, err := w.bw.Write(w.buf[:w.width]); err != nil {
		return fmt.Errorf("write %s: %w", filepath.Base(w.path), err)
	}
	w.count++

	return nil
}

// close is a no-op on a nil writer, as is abort.
func (w *narrowArrayWriter) close() error {
	if w == nil {
		return nil
	}
	var pad [arrayTailPad]byte
	if _, err := w.bw.Write(pad[:]); err != nil {
		return errors.Join(fmt.Errorf("write tail pad: %w", err), w.abort())
	}
	if err := w.bw.Flush(); err != nil {
		return errors.Join(fmt.Errorf("flush %s: %w", filepath.Base(w.path), err), w.abort())
	}
	head := EncodeHeader(Header{Magic: MagicNumber, Version: Version, Count: w.count, Width: uint32(w.width)})
	if _, err := w.f.WriteAt(head, 0); err != nil {
		return errors.Join(fmt.Errorf("write header: %w", err), w.abort())
	}
	w.f.startWriteback()
	if err := w.f.Close(); err != nil {
		return errors.Join(fmt.Errorf("close %s: %w", filepath.Base(w.path), err), removeIfErr(w.path))
	}

	return nil
}

func (w *narrowArrayWriter) abort() error {
	if w == nil {
		return nil
	}

	return errors.Join(w.f.Close(), removeIfErr(w.path))
}
