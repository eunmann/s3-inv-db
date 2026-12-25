package indexread

import "fmt"

// Direct is the objects directly under a prefix: in none of its child
// prefixes. Tiers is empty when there are none or the index has no tier
// data.
type Direct struct {
	Stats

	Tiers []TierBreakdown
}

// DirectObjects returns the objects directly under the prefix at pos,
// its totals minus its children's. It reads every child.
func (idx *Index) DirectObjects(pos uint64) (Direct, error) {
	span, err := idx.DescendantSpan(pos, 1)
	if err != nil {
		return Direct{}, err
	}
	var children Stats
	for p := span.Lo; p < span.Hi; p++ {
		st := idx.Stats(p)
		children.ObjectCount += st.ObjectCount
		children.TotalBytes += st.TotalBytes
	}

	return idx.DirectObjectsBeside(pos, children)
}

// DirectObjectsBeside is DirectObjects for a caller that has added up
// the children's stats. It reads their tiers only when the prefix has
// direct objects.
func (idx *Index) DirectObjectsBeside(pos uint64, children Stats) (Direct, error) {
	var t ownTally
	t.hold(idx.Stats(pos), nil)
	t.cede(children, nil)
	if t.valid() && t.stats().ObjectCount > 0 && idx.HasTierData() {
		t.hold(idx.Stats(pos), idx.TierBreakdown(pos))
		span, err := idx.DescendantSpan(pos, 1)
		if err != nil {
			return Direct{}, err
		}
		var buf []TierBreakdown
		for p := span.Lo; p < span.Hi; p++ {
			buf = idx.AppendTierBreakdown(buf[:0], p)
			t.cede(Stats{}, buf)
		}
	}
	if !t.valid() {
		return Direct{}, fmt.Errorf("%w: row %d holds less than its children", ErrIndexInconsistent, pos)
	}

	return Direct{Stats: t.stats(), Tiers: t.tiers()}, nil
}
