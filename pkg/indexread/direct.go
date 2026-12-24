package indexread

import (
	"fmt"

	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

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
	total := idx.Stats(pos)
	if children.ObjectCount > total.ObjectCount || children.TotalBytes > total.TotalBytes {
		return Direct{}, fmt.Errorf("%w: row %d holds %+v, its children %+v", ErrIndexInconsistent, pos, total, children)
	}
	d := Direct{ObjectCount: total.ObjectCount - children.ObjectCount, TotalBytes: total.TotalBytes - children.TotalBytes}
	if d.ObjectCount == 0 || !idx.HasTierData() {
		return d, nil
	}
	span, err := idx.DescendantSpan(pos, 1)
	if err != nil {
		return Direct{}, err
	}
	var buf []TierBreakdown
	var counts, bytes [tiers.NumTiers]uint64
	for p := span.Lo; p < span.Hi; p++ {
		buf = idx.AppendTierBreakdown(buf[:0], p)
		for _, tb := range buf {
			counts[tb.TierID] += tb.ObjectCount
			bytes[tb.TierID] += tb.Bytes
		}
	}
	for _, tb := range idx.TierBreakdown(pos) {
		if counts[tb.TierID] > tb.ObjectCount || bytes[tb.TierID] > tb.Bytes {
			return Direct{}, fmt.Errorf("%w: row %d's children hold more %s than it does", ErrIndexInconsistent, pos, tb.TierName)
		}
		tb.ObjectCount -= counts[tb.TierID]
		tb.Bytes -= bytes[tb.TierID]
		if tb.ObjectCount > 0 {
			d.Tiers = append(d.Tiers, tb)
		}
	}

	return d, nil
}
