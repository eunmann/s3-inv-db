package indexread

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/eunmann/s3-inv-db/pkg/format"
)

// spaceCuts are the cuts a partition tries, coarsest first, each one
// part in this many: 5%, 2%, 1%, 0.5% and 0.1%.
//
//nolint:gochecknoglobals // immutable list
var spaceCuts = [...]uint64{20, 50, 100, 200, 1000}

// finestCut is the last of spaceCuts.
const finestCut = 1000

// minExplained: parts that hold less than one part in this many of a
// split's bytes together are listed only when each is large.
const minExplained = 10

// Space splits a prefix's bytes over a few prefixes below it, at any
// depth: every byte is in exactly one part or in Rest.
type Space struct {
	// Parts are ordered by their own bytes, largest first, then by name.
	Parts []SpacePart
	// Rest is what no part holds.
	Rest  Stats
	Total Stats
	// RestTiers are Rest's storage classes.
	RestTiers []TierBreakdown
	// MinBytes is the least a part's own bytes may be: no prefix left
	// out has as much that isn't in a part below it. 0 without bytes.
	MinBytes uint64
	// Children is the prefix's child prefixes, and LargestChild the most
	// bytes one of them holds, 0 when that is under 0.1%: what to say of a
	// prefix without parts.
	Children     uint64
	LargestChild uint64

	work searchWork
}

// SpacePart is a prefix and what it holds outside the parts below it.
type SpacePart struct {
	Pos      uint64
	Own      Stats
	Total    Stats
	OwnTiers []TierBreakdown
	// Children is its child prefixes.
	Children uint64
	// Direct says it is a child of the split prefix.
	Direct bool
}

// SplitSpace splits the bytes under the prefix at pos. A prefix is a
// part when what it holds outside the parts below it is at least the cut:
// so a prefix with one child gives way to the child, and one whose bytes
// are spread over many small children stands for them. The cut is the
// coarsest of 5, 2, 1, 0.5 and 0.1% of the prefix's bytes that puts at
// least half of them in parts, or the finest when none does.
//
// It opens only prefixes of at least the cut's bytes, at most 1/cut per
// depth, and finds them through the depth blocks' levels, so its cost
// follows the cut and the depth, not the index's size.
//
// With maxParts, a cut that lists more is raised past the largest part
// over it and those about as large, so what is listed always stands out:
// a prefix spread evenly over more than maxParts children has no parts.
// Parts that hold under 10% together say little, so they are listed only
// when each holds 5%.
func (idx *Index) SplitSpace(pos uint64, maxParts int) (Space, error) {
	total := idx.Stats(pos)
	if total.TotalBytes == 0 {
		return Space{Total: total, Rest: total, RestTiers: idx.TierBreakdown(pos)}, nil
	}
	var work searchWork
	for _, k := range spaceCuts {
		minBytes := partOf(total.TotalBytes, k)
		s := bigSearch{b: idx, minBytes: minBytes}
		if err := s.run(sidePos{}, sidePos{pos: pos, ok: true}); err != nil {
			return Space{}, err
		}
		work.add(s.work)
		p := s.partition(minBytes)
		if k != finestCut && p.listed < total.TotalBytes-total.TotalBytes/2 {
			continue
		}

		return s.space(s.notable(p, maxParts, total.TotalBytes), total, work)
	}
	panic("unreachable: the finest cut always returns")
}

// partOf is 1/k of total, rounded up and at least 1.
func partOf(total, k uint64) uint64 { return max(1, total/k+min(1, total%k)) }

// Changes splits what changed under a prefix between two indexes over a
// few prefixes below it, at any depth, as Space splits its bytes.
type Changes struct {
	// Parts are ordered by how much their own bytes changed, largest
	// first, then by name.
	Parts []ChangePart
	// Before and After are the prefix's totals, RestBefore and RestAfter
	// what no part holds.
	Before, After         Stats
	RestBefore, RestAfter SideOwn
	// MinBytes is the least a part's own bytes may have changed by: no
	// prefix left out changed as much outside the parts below it. 0 when
	// neither side has bytes.
	MinBytes uint64
	// InBefore and InAfter say which index has the prefix.
	InBefore, InAfter bool

	work searchWork
}

// SideOwn is what a prefix holds in one index outside the parts below
// it.
type SideOwn struct {
	Stats

	Tiers []TierBreakdown
}

// ChangePart is a prefix and what changed in it outside the parts below
// it.
type ChangePart struct {
	Prefix              string
	OwnBefore, OwnAfter SideOwn
	// Before and After are its totals; zero where the index lacks it.
	Before, After     Stats
	InBefore, InAfter bool
	// Direct says it is a child of the split prefix.
	Direct bool
}

// SplitChanges splits what changed under prefix from before to after: a
// prefix is a part when its bytes outside the parts below it grew or
// shrank by at least the cut.
//
// It opens the prefixes that hold at least 0.1% of the larger side's
// bytes in either index, found as SplitSpace finds them; a smaller
// change is never listed. Of what those show moved, the cut is the
// coarsest of 5, 2, 1, 0.5 and 0.1% that puts at least half in parts, so
// a change spread over many children is one part, their parent. MaxParts
// and the 10% are as in SplitSpace, here of what moved: with maxParts of
// 20 or more, a prefix whose own change is 5% of it is always listed.
func SplitChanges(before, after *Index, prefix string, maxParts int) (Changes, error) {
	var c Changes
	var a, b sidePos
	a.pos, a.ok = before.Lookup(prefix)
	b.pos, b.ok = after.Lookup(prefix)
	c.InBefore, c.InAfter = a.ok, b.ok
	if a.ok {
		c.Before = before.Stats(a.pos)
	}
	if b.ok {
		c.After = after.Stats(b.pos)
	}
	size := max(c.Before.TotalBytes, c.After.TotalBytes)
	s := bigSearch{a: before, b: after, minBytes: partOf(size, finestCut)}
	if err := s.run(a, b); err != nil {
		return Changes{}, err
	}
	p := s.partition(s.minBytes)
	moved := p.listed + p.rest
	for _, k := range spaceCuts {
		coarse := partOf(moved, k)
		if coarse <= s.minBytes {
			break
		}
		if q := s.partition(coarse); q.listed >= moved-moved/2 {
			p = q

			break
		}
	}
	p = s.notable(p, maxParts, moved)
	if size > 0 {
		c.MinBytes = p.cut
	}

	return s.changes(p, c)
}

// sidePos is a prefix's position in one index, ok when the index has it.
type sidePos struct {
	pos uint64
	ok  bool
}

// bigSearch finds the prefixes under a root that hold at least minBytes
// in either of two indexes; a is nil to search one.
type bigSearch struct {
	a, b     *Index
	nodes    []bigNode
	blocks   []format.Span
	kids     [2][]uint64
	work     searchWork
	minBytes uint64
}

// searchWork counts what a search read.
type searchWork struct {
	opened, rows, bounds int
}

func (w *searchWork) add(o searchWork) {
	w.opened += o.opened
	w.rows += o.rows
	w.bounds += o.bounds
}

// bigNode is a prefix the search opened. Nodes are in key order, so a
// parent comes before its children.
type bigNode struct {
	a, b           sidePos
	statsA, statsB Stats
	parent         int32
}

// run opens the root, in nodes[0], and everything big below it.
func (s *bigSearch) run(a, b sidePos) error {
	return s.open(a, b, -1)
}

func (s *bigSearch) open(a, b sidePos, parent int32) error {
	n := bigNode{a: a, b: b, parent: parent}
	if a.ok {
		n.statsA = s.a.Stats(a.pos)
	}
	if b.ok {
		n.statsB = s.b.Stats(b.pos)
	}
	self := int32(len(s.nodes))
	s.nodes = append(s.nodes, n)
	s.work.opened++

	// The children go on two shared stacks, popped once visited.
	baseA, baseB := len(s.kids[0]), len(s.kids[1])
	defer func() { s.kids[0], s.kids[1] = s.kids[0][:baseA], s.kids[1][:baseB] }()
	if err := s.push(0, s.a, a); err != nil {
		return err
	}
	if err := s.push(1, s.b, b); err != nil {
		return err
	}
	endA, endB := len(s.kids[0]), len(s.kids[1])
	for i, j := baseA, baseB; i < endA || j < endB; {
		var ca, cb sidePos
		var c int
		switch {
		case i == endA:
			c = 1
		case j == endB:
			c = -1
		default:
			c = CompareChildNames(s.a, s.kids[0][i], s.b, s.kids[1][j])
		}
		if c <= 0 {
			ca = sidePos{pos: s.kids[0][i], ok: true}
			i++
		}
		if c >= 0 {
			cb = sidePos{pos: s.kids[1][j], ok: true}
			j++
		}
		if err := s.pair(&ca, &cb); err != nil {
			return err
		}
		if err := s.open(ca, cb, self); err != nil {
			return err
		}
	}

	return nil
}

// pair looks up in the other index a child only one has big.
func (s *bigSearch) pair(a, b *sidePos) error {
	if s.a == nil || (a.ok && b.ok) {
		return nil
	}
	from, to, have, miss := s.a, s.b, a, b
	if b.ok {
		from, to, have, miss = s.b, s.a, b, a
	}
	name, err := from.PrefixString(have.pos)
	if err != nil {
		return err
	}
	miss.pos, miss.ok = to.Lookup(name)

	return nil
}

// push appends idx's children of p that hold at least minBytes to a
// stack, in name order.
func (s *bigSearch) push(side int, idx *Index, p sidePos) error {
	if !p.ok {
		return nil
	}
	span, depth, err := idx.descendantSpanAt(p.pos, 1)
	if err != nil || span.Len() == 0 {
		return err
	}
	var bounds int
	s.blocks, bounds = idx.depthIndex.BlocksWithBytes(s.blocks[:0], depth, span, s.minBytes)
	s.work.bounds += bounds
	for _, rows := range s.blocks {
		s.work.rows += int(rows.Len())
		for c := rows.Lo; c < rows.Hi; c++ {
			if idx.Stats(c).TotalBytes >= s.minBytes {
				s.kids[side] = append(s.kids[side], c)
			}
		}
	}

	return nil
}

// partition is the nodes chosen as parts.
type partition struct {
	// owner is each node's nearest part, itself or above, or 0, the root,
	// which is the rest and never a part.
	owner []int32
	// parts are the chosen nodes, largest own change first.
	parts []int32
	// own is, for each part and the root, how far its own bytes moved.
	own map[int32]uint64
	// cut is the least a part's own bytes moved.
	cut uint64
	// listed and rest are the parts' and the root's own changes.
	listed, rest uint64
}

// partition picks the nodes whose bytes outside the parts below them
// differ by at least cut between the sides (with one index, from 0).
func (s *bigSearch) partition(cut uint64) partition {
	// below is what the parts under each node hold.
	below := make([][2]uint64, len(s.nodes))
	p := partition{cut: cut, owner: make([]int32, len(s.nodes)), own: make(map[int32]uint64)}
	for i := len(s.nodes) - 1; i >= 0; i-- {
		n := &s.nodes[i]
		before, after := n.statsA.TotalBytes-below[i][0], n.statsB.TotalBytes-below[i][1]
		moved := max(before, after) - min(before, after)
		if i == 0 {
			p.rest, p.own[0] = moved, moved

			break
		}
		up := &below[n.parent]
		if moved < cut {
			up[0] += below[i][0]
			up[1] += below[i][1]

			continue
		}
		up[0] += n.statsA.TotalBytes
		up[1] += n.statsB.TotalBytes
		p.own[int32(i)] = moved
		p.listed += moved
		p.parts = append(p.parts, int32(i))
	}
	for i := 1; i < len(s.nodes); i++ {
		if _, ok := p.own[int32(i)]; ok {
			p.owner[i] = int32(i)
		} else {
			p.owner[i] = p.owner[s.nodes[i].parent]
		}
	}
	slices.SortFunc(p.parts, func(x, y int32) int {
		return cmp.Or(cmp.Compare(p.own[y], p.own[x]), cmp.Compare(x, y))
	})

	return p
}

// notable is at most maxParts of p's parts (0 is no limit), and none that
// are there only by chance, of the total the root's bytes come to.
func (s *bigSearch) notable(p partition, maxParts int, total uint64) partition {
	large := partOf(total, spaceCuts[0])
	p = s.atMost(p, maxParts, large)
	if p.listed < partOf(total, minExplained) && p.cut < large {
		p = s.atMost(s.partition(large), maxParts, large)
	}

	return p
}

// atMost raises p's cut until at most maxParts are left. It takes along
// the parts up to a quarter larger than the first one over, except those
// of at least large.
func (s *bigSearch) atMost(p partition, maxParts int, large uint64) partition {
	for maxParts > 0 && len(p.parts) > maxParts {
		over := p.own[p.parts[maxParts]]
		p = s.partition(max(over+1, min(over+over/4, large)))
	}

	return p
}

// ownSide returns what each part, and the root at 0, holds in one index
// outside the parts below it.
func (s *bigSearch) ownSide(p partition, idx *Index, side func(*bigNode) sidePos) (map[int32]*ownTally, error) {
	own := make(map[int32]*ownTally, len(p.parts)+1)
	var buf []TierBreakdown
	for _, i := range append([]int32{0}, p.parts...) {
		own[i] = &ownTally{}
	}
	for i := range own {
		at := side(&s.nodes[i])
		if !at.ok {
			continue
		}
		stats := idx.Stats(at.pos)
		buf = idx.AppendTierBreakdown(buf[:0], at.pos)
		own[i].hold(stats, buf)
		if i != 0 {
			own[p.owner[s.nodes[i].parent]].cede(stats, buf)
		}
	}
	for i, t := range own {
		if !t.valid() {
			return nil, fmt.Errorf("%w: row %d holds less than prefixes below it", ErrIndexInconsistent, side(&s.nodes[i]).pos)
		}
	}

	return own, nil
}

// largestChild is the bytes of the root's largest child, 0 when it opened
// none.
func (s *bigSearch) largestChild() uint64 {
	largest := uint64(0)
	for i := range s.nodes {
		if s.nodes[i].parent == 0 {
			largest = max(largest, s.nodes[i].statsB.TotalBytes)
		}
	}

	return largest
}

func (s *bigSearch) space(p partition, total Stats, work searchWork) (Space, error) {
	own, err := s.ownSide(p, s.b, func(n *bigNode) sidePos { return n.b })
	if err != nil {
		return Space{}, err
	}
	children, err := s.b.DescendantSpan(s.nodes[0].b.pos, 1)
	if err != nil {
		return Space{}, err
	}
	out := Space{
		Parts: make([]SpacePart, 0, len(p.parts)), Total: total, MinBytes: p.cut,
		Children: children.Len(), LargestChild: s.largestChild(),
		Rest: own[0].stats(), RestTiers: own[0].tiers(), work: work,
	}
	for _, i := range p.parts {
		n := &s.nodes[i]
		span, err := s.b.DescendantSpan(n.b.pos, 1)
		if err != nil {
			return Space{}, err
		}
		out.Parts = append(out.Parts, SpacePart{
			Pos: n.b.pos, Own: own[i].stats(), OwnTiers: own[i].tiers(),
			Total: n.statsB, Children: span.Len(), Direct: n.parent == 0,
		})
	}

	return out, nil
}

func (s *bigSearch) changes(p partition, c Changes) (Changes, error) {
	before, err := s.ownSide(p, s.a, func(n *bigNode) sidePos { return n.a })
	if err != nil {
		return Changes{}, err
	}
	after, err := s.ownSide(p, s.b, func(n *bigNode) sidePos { return n.b })
	if err != nil {
		return Changes{}, err
	}
	c.work = s.work
	c.RestBefore, c.RestAfter = before[0].side(), after[0].side()
	c.Parts = make([]ChangePart, 0, len(p.parts))
	for _, i := range p.parts {
		n := &s.nodes[i]
		idx, pos := s.b, n.b.pos
		if !n.b.ok {
			idx, pos = s.a, n.a.pos
		}
		name, err := idx.PrefixString(pos)
		if err != nil {
			return Changes{}, err
		}
		c.Parts = append(c.Parts, ChangePart{
			Prefix: name, OwnBefore: before[i].side(), OwnAfter: after[i].side(),
			Before: n.statsA, After: n.statsB, InBefore: n.a.ok, InAfter: n.b.ok, Direct: n.parent == 0,
		})
	}

	return c, nil
}
