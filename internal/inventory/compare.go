package inventory

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"unsafe"

	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
)

// Compare-specific sort column identifiers. The numeric ones (objects /
// size / cost) deliberately reuse the Browse keys so the URLs read
// the same — only the comparator differs. Status is compare-only.
const (
	SortColCompareStatus = "status"
)

// Stable, distinct ranks for each CompareStatus so column sort can
// order rows by status. The numbers carry no meaning beyond keeping
// like-statuses together.
const (
	statusOrderAdded     = 1
	statusOrderRemoved   = 2
	statusOrderChanged   = 3
	statusOrderUnchanged = 4
	statusOrderUnknown   = 5
)

// StatusOrder returns a stable, distinct integer for each CompareStatus
// so the handler can sort rows by status column. Like-statuses cluster.
func StatusOrder(s CompareStatus) int {
	switch s {
	case CompareAdded:
		return statusOrderAdded
	case CompareRemoved:
		return statusOrderRemoved
	case CompareChanged:
		return statusOrderChanged
	case CompareUnchanged:
		return statusOrderUnchanged
	default:
		return statusOrderUnknown
	}
}

// NormalizeCompareSort clamps sort/dir from user input to the compare
// view's known sort columns. Unknown column falls back to "" which the
// handler treats as the "biggest absolute byte mover" default —
// preserves the current first-visit experience.
func NormalizeCompareSort(sortBy, dir string) SortParams {
	return normalizeSortParams(sortBy, dir,
		"",
		[]string{SortColSegment, SortColObjects, SortColSize, SortColCost, SortColCompareStatus},
		[]string{SortColSegment, SortColCompareStatus},
	)
}

// CompareSortLinks builds the per-column {sort, dir, indicator} bundle
// for the compare children table.
func CompareSortLinks(currentSort, currentDir string) map[string]BrowseSortLink {
	cols := []struct {
		key        string
		defaultDir string
	}{
		{SortColCompareStatus, SortDirAsc},
		{SortColSegment, SortDirAsc},
		{SortColObjects, SortDirDesc},
		{SortColSize, SortDirDesc},
		{SortColCost, SortDirDesc},
	}
	links := make(map[string]BrowseSortLink, len(cols))
	for _, c := range cols {
		link := BrowseSortLink{Sort: c.key, Dir: c.defaultDir}
		if c.key == currentSort {
			if currentDir == SortDirAsc {
				link.Dir = SortDirDesc
				link.Indicator = sortIndicatorAsc
			} else {
				link.Dir = SortDirAsc
				link.Indicator = sortIndicatorDesc
			}
		}
		links[c.key] = link
	}

	return links
}

// Compare-view types and pure helpers. Two loaded indexes are compared at
// one prefix to surface the deltas: how the totals moved, and which
// immediate-child segments grew, shrank, or appeared.

// CompareStatus classifies a child relative to the two runs.
//
//	CompareAdded     — present only in B (the "to" side)
//	CompareRemoved   — present only in A (the "from" side)
//	CompareChanged   — present in both, with a non-zero delta in objects,
//	                bytes, or tier mix (which surfaces as a cost delta
//	                even when objects/bytes are unchanged)
//	CompareUnchanged — present in both with all measured fields equal
type CompareStatus uint8

// Compare status constants. String values match the user-facing badge
// labels in the template so a rename catches both ends. CompareUnknown
// is the zero value: an unclassified row would otherwise default to
// "unchanged" silently. The classifier always returns one of the four
// real states; CompareUnknown only fires if a row is constructed
// without classification, which surfaces immediately in the UI.
const (
	CompareUnknown CompareStatus = iota
	CompareUnchanged
	CompareAdded
	CompareRemoved
	CompareChanged
)

// String returns the user-facing label for the status. Templates render
// {{.Status}} directly into the badge text.
func (s CompareStatus) String() string {
	switch s {
	case CompareAdded:
		return "added"
	case CompareRemoved:
		return "removed"
	case CompareChanged:
		return "changed"
	case CompareUnchanged:
		return "unchanged"
	default:
		return "unknown"
	}
}

// CompareNumeric pairs a before/after value with its signed delta.
// Delta is the int64 of (after - before) so callers can format growth
// (positive, green) or shrinkage (negative, red) symmetrically.
type CompareNumeric struct {
	Before uint64
	After  uint64
	Delta  int64
}

// CompareSelf is the prefix-level comparison: how the totals moved between runs
// at this exact prefix. NotFoundInA/NotFoundInB report whether the
// prefix exists in either side — when both are false the page renders
// the empty state. CostBefore/CostAfter are the monthly storage costs in
// microdollars (zero without a cost function or tier data).
type CompareSelf struct {
	Prefix      string
	Objects     CompareNumeric
	Bytes       CompareNumeric
	CostBefore  uint64
	CostAfter   uint64
	NotFoundInA bool
	NotFoundInB bool
	PricedA     bool
	PricedB     bool
	// NoStorageClassA and NoStorageClassB: that run's inventory has no
	// StorageClass column. With either, no cost is compared.
	NoStorageClassA bool
	NoStorageClassB bool
}

// CompareChild is one immediate-child segment comparison. CostBefore and
// CostAfter are its monthly storage costs in microdollars; PricedA and
// PricedB are set on the sides that hold a storage class with a price.
type CompareChild struct {
	Segment     string
	Prefix      string
	Objects     CompareNumeric
	Bytes       CompareNumeric
	CostBefore  uint64
	CostAfter   uint64
	Status      CompareStatus
	HasChildren bool
	PricedA     bool
	PricedB     bool
}

// CompareQuery selects the filter, order and page of one compare level.
type CompareQuery struct {
	SortBy        string
	Dir           string
	Page          int
	PageSize      int
	HideUnchanged bool
}

// CompareCostFunc returns the monthly storage cost of pos in idx, in
// microdollars, and whether any of it has a price. CompareLevel prices every child with it when sorting by
// cost, and otherwise only the prefix itself and the visible rows.
type CompareCostFunc func(idx *indexread.Index, pos uint64) (uint64, bool)

// CompareStatusCounts counts every child of the level by status, before
// HideUnchanged filtering.
type CompareStatusCounts struct {
	Added, Removed, Changed, Unchanged int
}

// CompareLevelData is one compare level: the prefix's own deltas, the
// requested page of children (fully built), and totals over all children.
type CompareLevelData struct {
	Self       CompareSelf
	Children   []CompareChild
	Pagination BrowsePagination
	Counts     CompareStatusCounts
	// DirectA and DirectB are the objects directly under the prefix on
	// each side; no row of Children holds them.
	DirectA, DirectB indexread.Direct
	// Total is the number of children after HideUnchanged filtering.
	Total int
}

// compareRow is one child as positions and its status; stats, strings
// and costs are re-read for the visible page alone.
type compareRow struct {
	posA, posB uint64
	inA, inB   bool
	status     CompareStatus
}

// packedRow is a compareRow as kept for a whole level: positions as
// offsets into each side's span of children, absentChild when missing.
type packedRow struct {
	a, b   uint32
	status CompareStatus
}

const absentChild = math.MaxUint32

// comparedLevel is every child of a level in name order, whatever order
// or filter a view asks for.
type comparedLevel struct {
	rows             []packedRow
	loA, loB         uint64 // each side's first child
	counts           CompareStatusCounts
	directA, directB indexread.Direct
}

func (l *comparedLevel) row(i uint32) compareRow {
	p := l.rows[i]
	r := compareRow{status: p.status, inA: p.a != absentChild, inB: p.b != absentChild}
	if r.inA {
		r.posA = l.loA + uint64(p.a)
	}
	if r.inB {
		r.posB = l.loB + uint64(p.b)
	}

	return r
}

// CompareLevel compares two indexes at one prefix and returns the
// self-delta plus the requested page of children present in either side.
// A large level's merged rows and each order of them viewed are kept (see
// LevelCache): both indexes' children are read once per level, and a view
// of an order seen before is O(log n + page). Cost prices every child
// only when sorting by cost.
func (c *LevelCache) CompareLevel(a, b *indexread.Index, prefix string, q CompareQuery, cost CompareCostFunc) (CompareLevelData, error) {
	posA, okA := a.Lookup(prefix)
	posB, okB := b.Lookup(prefix)
	if a.NoStorageClass() || b.NoStorageClass() {
		cost = nil // a cost on one side only would read as a change
	}
	out := CompareLevelData{Self: compareSelf(a, b, prefix, posA, okA, posB, okB, cost)}
	if !okA && !okB {
		return out, nil
	}

	key := levelKey{view: viewCompare, a: a.Identity(), b: b.Identity(), posA: posA, posB: posB, okA: okA, okB: okB}
	level, err := c.level(key, func() (*levelEntry, error) {
		l, err := mergeLevel(a, b, posA, okA, posB, okB)
		if err != nil {
			return nil, err
		}

		return &levelEntry{compared: l, children: len(l.rows), bytes: int64(cap(l.rows)) * int64(unsafe.Sizeof(packedRow{}))}, nil
	})
	if err != nil {
		return out, err
	}
	compared := level.compared
	out.Counts = level.compared.counts
	out.DirectA, out.DirectB = level.compared.directA, level.compared.directB
	if cost == nil {
		out.DirectA.Tiers, out.DirectB.Tiers = nil, nil
	}

	key.view, key.sortBy, key.dir, key.hideUnchanged = viewCompareOrder, q.SortBy, q.Dir, q.HideUnchanged
	ordered, err := c.level(key, func() (*levelEntry, error) {
		order := compareOrder(a, b, compared, q, cost)

		return &levelEntry{order: order, children: len(compared.rows), bytes: int64(cap(order)) * int64(unsafe.Sizeof(order[0]))}, nil
	})
	if err != nil {
		return out, err
	}

	out.Total = len(ordered.order)
	out.Pagination = Paginate(out.Total, q.Page, q.PageSize)
	if p := out.Pagination; p.FirstRow > 0 {
		out.Children = make([]CompareChild, 0, p.LastRow-p.FirstRow+1)
		for _, i := range ordered.order[p.FirstRow-1 : p.LastRow] {
			row := compared.row(i)
			child, err := buildCompareChild(a, b, &row, cost)
			if err != nil {
				return out, err
			}
			out.Children = append(out.Children, child)
		}
	}

	return out, nil
}

func compareSelf(a, b *indexread.Index, prefix string, posA uint64, okA bool, posB uint64, okB bool, cost CompareCostFunc) CompareSelf {
	self := CompareSelf{Prefix: prefix, NotFoundInA: !okA, NotFoundInB: !okB}
	if !okA && !okB {
		return self
	}
	self.NoStorageClassA = a.NoStorageClass()
	self.NoStorageClassB = b.NoStorageClass()
	if okA {
		st := a.Stats(posA)
		self.Objects.Before = st.ObjectCount
		self.Bytes.Before = st.TotalBytes
		if cost != nil {
			self.CostBefore, self.PricedA = cost(a, posA)
		}
	}
	if okB {
		st := b.Stats(posB)
		self.Objects.After = st.ObjectCount
		self.Bytes.After = st.TotalBytes
		if cost != nil {
			self.CostAfter, self.PricedB = cost(b, posB)
		}
	}
	self.Objects.Delta = int64(self.Objects.After) - int64(self.Objects.Before)
	self.Bytes.Delta = int64(self.Bytes.After) - int64(self.Bytes.Before)

	return self
}

func (c *CompareStatusCounts) add(s CompareStatus) {
	switch s {
	case CompareAdded:
		c.Added++
	case CompareRemoved:
		c.Removed++
	case CompareChanged:
		c.Changed++
	case CompareUnchanged:
		c.Unchanged++
	case CompareUnknown:
	}
}

// childSpan is the span of parent's children; empty when the prefix is
// missing on that side.
func childSpan(idx *indexread.Index, parent uint64, ok bool) (format.Span, error) {
	if !ok {
		return format.Span{}, nil
	}
	span, err := idx.DescendantSpan(parent, 1)
	if err != nil {
		return format.Span{}, fmt.Errorf("children: %w", err)
	}

	return span, nil
}

func addStats(sum *indexread.Stats, st indexread.Stats) {
	sum.ObjectCount += st.ObjectCount
	sum.TotalBytes += st.TotalBytes
}

// directObjects is parent's direct objects, none when the prefix is
// missing on that side; children is its children's stats added up.
func directObjects(idx *indexread.Index, parent uint64, ok bool, children indexread.Stats) (indexread.Direct, error) {
	if !ok {
		return indexread.Direct{}, nil
	}
	d, err := idx.DirectObjectsBeside(parent, children)
	if err != nil {
		return indexread.Direct{}, fmt.Errorf("direct objects: %w", err)
	}

	return d, nil
}

// mergeLevel joins the prefix's children in both indexes, each in index
// (preorder) order, into one row per child name. Preorder is byte order
// of the full prefix, i.e. of each name with its trailing slash:
// "2024-x/" < "2024/" because '-' < '/'. Comparing the bare names would
// split such siblings into an "added" and a "removed". Rows come out in
// that order.
func mergeLevel(a, b *indexread.Index, posA uint64, okA bool, posB uint64, okB bool) (*comparedLevel, error) {
	out := &comparedLevel{}
	sa, err := childSpan(a, posA, okA)
	if err != nil {
		return nil, err
	}
	sb, err := childSpan(b, posB, okB)
	if err != nil {
		return nil, err
	}
	out.loA, out.loB = sa.Lo, sb.Lo

	var sumA, sumB indexread.Stats
	var tiers tierScratch
	na, nb := sa.Len(), sb.Len()
	out.rows = make([]packedRow, 0, max(na, nb))
	var i, j uint64
	for i < na || j < nb {
		var r compareRow
		p := packedRow{a: absentChild, b: absentChild}
		if i < na {
			r.posA = a.SpanPosition(sa, i)
		}
		if j < nb {
			r.posB = b.SpanPosition(sb, j)
		}
		var c int
		switch {
		case i == na:
			c = 1
		case j == nb:
			c = -1
		default:
			c = indexread.CompareChildNames(a, r.posA, b, r.posB)
		}
		var stA, stB indexread.Stats
		if r.inA = c <= 0; r.inA {
			p.a = uint32(i)
			stA = a.Stats(r.posA)
			addStats(&sumA, stA)
			i++
		}
		if r.inB = c >= 0; r.inB {
			p.b = uint32(j)
			stB = b.Stats(r.posB)
			addStats(&sumB, stB)
			j++
		}
		p.status = classifyRow(a, b, &r, stA == stB, &tiers)
		out.counts.add(p.status)
		out.rows = append(out.rows, p)
	}
	if out.directA, err = directObjects(a, posA, okA, sumA); err != nil {
		return nil, err
	}
	if out.directB, err = directObjects(b, posB, okB, sumB); err != nil {
		return nil, err
	}

	return out, nil
}

// compareOrder returns the indexes of the rows q shows, in its order.
// With no explicit column the biggest absolute byte movers come first.
// Names, and ties in every column, sort in S3 key order, ascending
// ("2024-01" before "2024").
func compareOrder(a, b *indexread.Index, l *comparedLevel, q CompareQuery, cost CompareCostFunc) []uint32 {
	desc := q.Dir == SortDirDesc
	if !slices.Contains([]string{SortColCompareStatus, SortColObjects, SortColSize, SortColCost, SortColSegment}, q.SortBy) {
		desc = true
	}
	keys := make([]childKey, 0, len(l.rows))
	for i := range l.rows {
		if q.HideUnchanged && l.rows[i].status == CompareUnchanged {
			continue
		}
		r := l.row(uint32(i))
		keys = append(keys, childKey{pos: uint64(i), metric: compareSortKey(a, b, &r, q.SortBy, cost)})
	}
	if q.SortBy == SortColSegment {
		if desc {
			slices.Reverse(keys)
		}
	} else {
		radixSortKeys(keys, desc)
	}
	order := make([]uint32, len(keys))
	for i, k := range keys {
		order[i] = uint32(k.pos)
	}

	return order
}

// rowDeltas returns how a row's objects and bytes changed; a side it is
// missing on counts as zero.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func rowDeltas(a, b *indexread.Index, r *compareRow) (int64, int64) {
	var stA, stB indexread.Stats
	if r.inA {
		stA = a.Stats(r.posA)
	}
	if r.inB {
		stB = b.Stats(r.posB)
	}

	return int64(stB.ObjectCount) - int64(stA.ObjectCount), int64(stB.TotalBytes) - int64(stA.TotalBytes)
}

// compareSortKey maps the row's value in the sort column to a uint64
// whose ascending order is the column's ascending order: signed deltas
// are offset by 2^63, the default column is the absolute byte delta.
func compareSortKey(a, b *indexread.Index, r *compareRow, sortBy string, cost CompareCostFunc) uint64 {
	switch sortBy {
	case SortColCompareStatus:
		return uint64(StatusOrder(r.status))
	case SortColSegment:
		return 0
	case SortColCost:
		if cost == nil {
			return 0
		}

		return signedKey(int64(rowCost(b, r.posB, r.inB, cost)) - int64(rowCost(a, r.posA, r.inA, cost)))
	}
	objects, bytes := rowDeltas(a, b, r)
	switch sortBy {
	case SortColObjects:
		return signedKey(objects)
	case SortColSize:
		return signedKey(bytes)
	default:
		return absDelta(bytes)
	}
}

// signBit is the int64 sign bit as a uint64.
const signBit = uint64(1) << 63

// signedKey maps int64 order onto uint64 order.
func signedKey(v int64) uint64 { return uint64(v) ^ signBit }

// lastSegment returns the last segment of a prefix ("2024" for
// "data/2024/"), as a substring of it.
func lastSegment(prefix string) string {
	if prefix == "" {
		return ""
	}
	name := prefix[:len(prefix)-1]

	return name[strings.LastIndexByte(name, '/')+1:]
}

// tierScratch holds two reusable tier breakdowns, so classifying rows
// allocates nothing per row.
type tierScratch struct {
	a, b []indexread.TierBreakdown
}

// classifyRow: present on one side only is Added/Removed; present on
// both is Changed if objects, bytes or the tier mix, where both know
// it, moved. The tier mix is read only when objects and bytes are equal.
func classifyRow(a, b *indexread.Index, r *compareRow, sameStats bool, tiers *tierScratch) CompareStatus {
	switch {
	case !r.inA:
		return CompareAdded
	case !r.inB:
		return CompareRemoved
	case !sameStats:
		return CompareChanged
	case a.NoStorageClass() || b.NoStorageClass():
		return CompareUnchanged
	}
	tiers.a = a.AppendTierBreakdown(tiers.a[:0], r.posA)
	tiers.b = b.AppendTierBreakdown(tiers.b[:0], r.posB)
	if !indexread.TiersEqual(tiers.a, tiers.b) {
		return CompareChanged
	}

	return CompareUnchanged
}

func rowCost(idx *indexread.Index, pos uint64, present bool, cost CompareCostFunc) uint64 {
	if !present {
		return 0
	}
	c, _ := cost(idx, pos)

	return c
}

func absDelta(v int64) uint64 {
	if v < 0 {
		return uint64(-v)
	}

	return uint64(v)
}

// buildCompareChild materialises one visible row: its strings, stats and
// costs.
func buildCompareChild(a, b *indexread.Index, r *compareRow, cost CompareCostFunc) (CompareChild, error) {
	idx, pos := a, r.posA
	if !r.inA {
		idx, pos = b, r.posB
	}
	full, err := idx.PrefixString(pos)
	if err != nil {
		return CompareChild{}, fmt.Errorf("child row: %w", err)
	}
	c := CompareChild{
		Segment: lastSegment(full),
		Prefix:  full,
		Status:  r.status,
	}
	if r.inA {
		st := a.Stats(r.posA)
		c.Objects.Before, c.Bytes.Before = st.ObjectCount, st.TotalBytes
		c.HasChildren = a.HasChildren(r.posA)
		if cost != nil {
			c.CostBefore, c.PricedA = cost(a, r.posA)
		}
	}
	if r.inB {
		st := b.Stats(r.posB)
		c.Objects.After, c.Bytes.After = st.ObjectCount, st.TotalBytes
		c.HasChildren = c.HasChildren || b.HasChildren(r.posB)
		if cost != nil {
			c.CostAfter, c.PricedB = cost(b, r.posB)
		}
	}
	c.Objects.Delta = int64(c.Objects.After) - int64(c.Objects.Before)
	c.Bytes.Delta = int64(c.Bytes.After) - int64(c.Bytes.Before)

	return c, nil
}
