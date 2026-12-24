package indexread

import "github.com/eunmann/s3-inv-db/pkg/tiers"

// ownTally is what a prefix holds outside some disjoint prefixes below
// it: its totals and storage classes less theirs.
type ownTally struct {
	held, ceded Stats
	classes     []TierBreakdown // the prefix's
	cededTiers  *[tiers.NumTiers]classStats
}

// classStats is a storage class's objects and, among them, its
// noncurrent versions.
type classStats struct{ all, old Stats }

// hold gives the tally its prefix's stats; classes is copied.
func (t *ownTally) hold(s Stats, classes []TierBreakdown) {
	t.held = s
	t.classes = append(t.classes[:0], classes...)
}

// cede takes out a prefix below.
func (t *ownTally) cede(s Stats, classes []TierBreakdown) {
	t.ceded.ObjectCount += s.ObjectCount
	t.ceded.TotalBytes += s.TotalBytes
	if t.cededTiers == nil && len(classes) > 0 {
		t.cededTiers = new([tiers.NumTiers]classStats)
	}
	for _, tb := range classes {
		c := &t.cededTiers[tb.TierID]
		c.all.ObjectCount += tb.ObjectCount
		c.all.TotalBytes += tb.Bytes
		c.old.ObjectCount += tb.NoncurrentCount
		c.old.TotalBytes += tb.NoncurrentBytes
	}
}

// valid reports whether the prefix holds at least what it ceded, in
// every storage class, as it does in an undamaged index.
func (t *ownTally) valid() bool {
	if t.ceded.ObjectCount > t.held.ObjectCount || t.ceded.TotalBytes > t.held.TotalBytes {
		return false
	}
	if t.cededTiers == nil {
		return true
	}
	left := *t.cededTiers
	for _, tb := range t.classes {
		c := &left[tb.TierID]
		if c.all.ObjectCount > tb.ObjectCount || c.all.TotalBytes > tb.Bytes ||
			c.old.ObjectCount > tb.NoncurrentCount || c.old.TotalBytes > tb.NoncurrentBytes {
			return false
		}
		*c = classStats{}
	}

	return left == [tiers.NumTiers]classStats{}
}

// stats is what the prefix holds itself; the tally must be valid, as
// for tiers.
func (t *ownTally) stats() Stats {
	return Stats{
		ObjectCount: t.held.ObjectCount - t.ceded.ObjectCount,
		TotalBytes:  t.held.TotalBytes - t.ceded.TotalBytes,
	}
}

// tiers is the storage classes of what the prefix holds itself, those
// with none left out.
func (t *ownTally) tiers() []TierBreakdown {
	if t.cededTiers == nil {
		return t.classes
	}
	var out []TierBreakdown
	for _, tb := range t.classes {
		c := t.cededTiers[tb.TierID]
		tb.ObjectCount -= c.all.ObjectCount
		tb.Bytes -= c.all.TotalBytes
		tb.NoncurrentCount -= c.old.ObjectCount
		tb.NoncurrentBytes -= c.old.TotalBytes
		if tb.ObjectCount != 0 || tb.Bytes != 0 {
			out = append(out, tb)
		}
	}

	return out
}

func (t *ownTally) side() SideOwn { return SideOwn{Stats: t.stats(), Tiers: t.tiers()} }
