package extsort

import "github.com/eunmann/s3-inv-db/pkg/tiers"

// AddTier adds count objects of size bytes in all, of tier id or, for a
// tiers.Noncurrent ID, that class's noncurrent versions.
func (r *PrefixRow) AddTier(id tiers.ID, count, size uint64) {
	one := PrefixRow{Count: count, TotalBytes: size, Class: id.Class()}
	if id.IsNoncurrent() {
		one.Old, one.OldBytes = count, size
	}
	if r.Count|r.TotalBytes == 0 && len(r.Classes) == 0 {
		r.Class = one.Class
	}
	r.Merge(&one)
}

// Tier returns what AddTier added to id.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (r *PrefixRow) Tier(id tiers.ID) (uint64, uint64) {
	for _, c := range r.appendClasses(nil) {
		switch {
		case c.Class != id.Class():
		case id.IsNoncurrent():
			return c.Old, c.OldBytes
		default:
			return c.Count - c.Old, c.Bytes - c.OldBytes
		}
	}

	return 0, 0
}

// cloneRow returns a copy of r that outlives its next use.
func cloneRow(r *PrefixRow) PrefixRow {
	var c PrefixRow
	c.copyFrom(r)

	return c
}
