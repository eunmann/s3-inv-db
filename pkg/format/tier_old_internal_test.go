package format

import (
	"math/rand/v2"
	"testing"
)

// oldFilesSize is what the old files take at w: the slots, and with
// exceptions the patch.
func oldFilesSize(p *oldPlan, w tierSlotWidths, exceptions uint64) uint64 {
	size := p.rows * uint64(w.slotBytes())
	if exceptions > 0 {
		words := bitWords(p.rows)
		size += 2*HeaderSize + 8*words + 8*((words+rankBlockWords-1)/rankBlockWords) + 8*oldPatchFields*exceptions
	}

	return size
}

// TestOldPlanWidthsAreTheSmallest: the widths picked leave the old files
// no larger than any others that hold every value or patch few enough.
func TestOldPlanWidthsAreTheSmallest(t *testing.T) {
	type need struct{ count, bytes, rows uint64 }
	const random = 200
	mixes := make([][]need, 0, random+2)
	mixes = append(mixes, []need{{1, 1 << 30, 1000}},
		// The count's rare values and the bytes' rare values are in
		// different rows, so narrowing either alone is best.
		[]need{{1, 1 << 30, 994_000}, {1, 1 << 45, 3000}, {1 << 30, 1 << 30, 3000}})
	rng := rand.New(rand.NewPCG(5, 6))
	for range random {
		mix := make([]need, 0, 5)
		mix = append(mix, need{1 << rng.IntN(16), 1 << rng.IntN(40), 1_000_000})
		for range 1 + rng.IntN(4) {
			mix = append(mix, need{1 << rng.IntN(60), 1 << rng.IntN(60), uint64(rng.IntN(4000))})
		}
		mixes = append(mixes, mix)
	}
	for i, mix := range mixes {
		var p oldPlan
		for _, n := range mix {
			if n.rows == 0 {
				continue
			}
			p.rows += n.rows
			p.hist[fieldNeed(n.count)][fieldNeed(n.bytes)] += n.rows
			p.all.add(n.count, n.bytes)
		}
		w, exceptions := p.widths()
		got := oldFilesSize(&p, w, exceptions)
		for wc := uint8(1); wc <= 8; wc++ {
			for wb := uint8(1); wb <= 8; wb++ {
				e := countBytesExceptions(&p.hist, wc, wb)
				other := tierSlotWidths{count: wc, bytes: wb}
				if e == 0 && other != p.all.widths() || !patchFeasible(e, p.rows) {
					continue
				}
				if size := oldFilesSize(&p, other, e); size < got {
					t.Errorf("mix %d: picked %+v at %d bytes; %+v takes %d", i, w, got, other, size)
				}
			}
		}
	}
}
