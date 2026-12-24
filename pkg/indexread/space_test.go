package indexread_test

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

// The space tests check SplitSpace and SplitChanges against the
// definition worked out over every prefix of the plain object list,
// never the index.

// scanNode is a prefix as a direct scan of the objects gives it.
type scanNode struct {
	stats indexread.Stats
	tiers map[tiers.ID]indexread.Stats // by slot, noncurrent apart
	kids  map[string]bool
}

type scan map[string]*scanNode

func scanObjects(objects []testObject) scan {
	s := scan{}
	node := func(p string) *scanNode {
		n := s[p]
		if n == nil {
			n = &scanNode{tiers: map[tiers.ID]indexread.Stats{}, kids: map[string]bool{}}
			s[p] = n
		}

		return n
	}
	node("")
	for _, o := range objects {
		parent := ""
		for i := 0; ; {
			n := node(parent)
			n.stats.ObjectCount++
			n.stats.TotalBytes += o.Size
			t := n.tiers[o.TierID]
			t.ObjectCount++
			t.TotalBytes += o.Size
			n.tiers[o.TierID] = t
			slash := strings.IndexByte(o.Key[i:], '/')
			if slash < 0 {
				break
			}
			i += slash + 1
			n.kids[o.Key[:i]] = true
			parent = o.Key[:i]
		}
	}

	return s
}

// scanPart is a part of the split by its definition.
type scanPart struct {
	prefix        string
	before, after ownScan
	moved         uint64
}

// scanSplit is a whole split: its parts, largest first, what is left at
// the root, and the least a part moved.
type scanSplit struct {
	parts    []scanPart
	rest     scanPart
	minBytes uint64
}

// ownScan is what a prefix holds on one side less the parts below it.
type ownScan struct {
	stats indexread.Stats
	tiers map[tiers.ID]indexread.Stats
}

func (o *ownScan) add(p ownScan) {
	o.stats.ObjectCount += p.stats.ObjectCount
	o.stats.TotalBytes += p.stats.TotalBytes
	for id, t := range p.tiers {
		if o.tiers == nil {
			o.tiers = map[tiers.ID]indexread.Stats{}
		}
		h := o.tiers[id]
		h.ObjectCount += t.ObjectCount
		h.TotalBytes += t.TotalBytes
		o.tiers[id] = h
	}
}

func (s scan) less(prefix string, below ownScan) ownScan {
	n := s[prefix]
	if n == nil {
		return ownScan{}
	}
	out := ownScan{stats: indexread.Stats{
		ObjectCount: n.stats.ObjectCount - below.stats.ObjectCount,
		TotalBytes:  n.stats.TotalBytes - below.stats.TotalBytes,
	}, tiers: map[tiers.ID]indexread.Stats{}}
	for id, t := range n.tiers {
		b := below.tiers[id]
		t.ObjectCount -= b.ObjectCount
		t.TotalBytes -= b.TotalBytes
		if t != (indexread.Stats{}) {
			out.tiers[id] = t
		}
	}

	return out
}

// splitScan visits every prefix under root on either side, bottom up,
// and returns those whose own bytes differ by at least minBytes, largest
// first, and what is left at root.
func splitScan(before, after scan, root string, minBytes uint64) scanSplit {
	out := scanSplit{minBytes: minBytes}
	var visit func(prefix string) (ownScan, ownScan)
	visit = func(prefix string) (ownScan, ownScan) {
		var belowA, belowB ownScan
		kids := map[string]bool{}
		for _, s := range []scan{before, after} {
			if n := s[prefix]; n != nil {
				for k := range n.kids {
					kids[k] = true
				}
			}
		}
		for k := range kids {
			a, b := visit(k)
			belowA.add(a)
			belowB.add(b)
		}
		p := scanPart{prefix: prefix, before: before.less(prefix, belowA), after: after.less(prefix, belowB)}
		x, y := p.before.stats.TotalBytes, p.after.stats.TotalBytes
		p.moved = max(x, y) - min(x, y)
		if prefix == root {
			out.rest = p

			return ownScan{}, ownScan{}
		}
		if p.moved < minBytes {
			return belowA, belowB
		}
		out.parts = append(out.parts, p)

		return before.less(prefix, ownScan{}), after.less(prefix, ownScan{})
	}
	visit(root)
	slices.SortFunc(out.parts, func(a, b scanPart) int {
		return cmp.Or(cmp.Compare(b.moved, a.moved), cmp.Compare(a.prefix, b.prefix))
	})

	return out
}

func partOf(total, k uint64) uint64 { return max(1, (total+k-1)/k) }

func movedBy(parts []scanPart) uint64 {
	var sum uint64
	for _, p := range parts {
		sum += p.moved
	}

	return sum
}

// largestKid is the bytes of root's largest child.
func (s scan) largestKid(root string) uint64 {
	var largest uint64
	for k := range s[root].kids {
		largest = max(largest, s[k].stats.TotalBytes)
	}

	return largest
}

// notable drops p's parts over maxParts with those up to a quarter
// larger, and all under 5% when they come to less than 10%.
func notable(p scanSplit, maxParts int, total uint64, at func(minBytes uint64) scanSplit) scanSplit {
	large := partOf(total, 20)
	atMost := func(p scanSplit) scanSplit {
		for maxParts > 0 && len(p.parts) > maxParts {
			over := p.parts[maxParts].moved
			p = at(max(over+1, min(over+over/4, large)))
		}

		return p
	}
	p = atMost(p)
	if movedBy(p.parts) < partOf(total, 10) && p.minBytes < large {
		p = atMost(at(large))
	}

	return p
}

// wantSpace is SplitSpace by its definition.
func wantSpace(s scan, root string, maxParts int) scanSplit {
	at := func(minBytes uint64) scanSplit { return splitScan(nil, s, root, minBytes) }

	return notable(uncappedSpace(s, root), maxParts, s[root].stats.TotalBytes, at)
}

func uncappedSpace(s scan, root string) scanSplit {
	total := s[root].stats.TotalBytes
	for _, k := range []uint64{20, 50, 100, 200} {
		if p := splitScan(nil, s, root, partOf(total, k)); 2*movedBy(p.parts) >= total {
			return p
		}
	}

	return splitScan(nil, s, root, partOf(total, 1000))
}

// wantChanges is SplitChanges by its definition.
func wantChanges(before, after scan, root string, maxParts int) scanSplit {
	at := func(minBytes uint64) scanSplit { return splitScan(before, after, root, minBytes) }

	p, moved := uncappedChanges(before, after, root)

	return notable(p, maxParts, moved, at)
}

//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func uncappedChanges(before, after scan, root string) (scanSplit, uint64) {
	var size uint64
	for _, s := range []scan{before, after} {
		if n := s[root]; n != nil {
			size = max(size, n.stats.TotalBytes)
		}
	}
	finest := splitScan(before, after, root, partOf(size, 1000))
	moved := movedBy(finest.parts) + finest.rest.moved
	for _, k := range []uint64{20, 50, 100, 200, 1000} {
		minBytes := partOf(moved, k)
		if minBytes <= finest.minBytes {
			break
		}
		if p := splitScan(before, after, root, minBytes); 2*movedBy(p.parts) >= moved {
			return p, moved
		}
	}

	return finest, moved
}

// spaceShapes are object lists whose bytes lie differently in the tree.
// Each takes a run number: later runs add, remove, grow and shrink.
var spaceShapes = map[string]func(rng *rand.Rand, run int) []testObject{
	"random tree": func(rng *rand.Rand, run int) []testObject {
		return randomTree(rng, 1500, 6, 4, run, func() uint64 { return rng.Uint64N(1 << 30) })
	},
	"heavy tail": func(rng *rand.Rand, run int) []testObject {
		return randomTree(rng, 1500, 9, 3, run, func() uint64 { return rng.Uint64N(1<<40) >> rng.UintN(40) })
	},
	"equal sizes": func(rng *rand.Rand, run int) []testObject {
		return randomTree(rng, 1000, 4, 5, run, func() uint64 { return 1000 })
	},
	"mostly empty objects": func(rng *rand.Rand, run int) []testObject {
		return randomTree(rng, 600, 5, 4, run, func() uint64 {
			return uint64(max(0, rng.IntN(12)-9))
		})
	},
	"no bytes": func(rng *rand.Rand, run int) []testObject {
		return randomTree(rng, 200, 4, 4, run, func() uint64 { return 0 })
	},
	"one wide level": func(rng *rand.Rand, run int) []testObject {
		// Past 64 blocks of 64, so the search starts above the blocks.
		var out []testObject
		for i := range 9000 {
			size := rng.Uint64N(100)
			if i%1700 == run*3 {
				size = 1 << 22
			}
			out = append(out, testObject{Key: fmt.Sprintf("wide/k%05d/x", i), Size: size})
		}

		return append(out, testObject{Key: "other/x", Size: 1 << 20})
	},
	"chains": func(rng *rand.Rand, run int) []testObject {
		out := make([]testObject, 0, 12*(4+run))
		for i := range 12 {
			chain := strings.Repeat(fmt.Sprintf("c%d/", i), 1+rng.IntN(60))
			for j := range 4 + run {
				out = append(out, testObject{Key: fmt.Sprintf("%sd%d/x", chain, j), Size: rng.Uint64N(1 << 20)})
			}
		}

		return out
	},
	"one object at the root": func(_ *rand.Rand, run int) []testObject {
		return []testObject{{Key: "x", Size: uint64(1 + run)}}
	},
}

// randomTree is n objects in directories of up to depth levels, each
// level one of fan names; a later run drops some and renames others.
func randomTree(rng *rand.Rand, n, depth, fan, run int, size func() uint64) []testObject {
	ids := []tiers.ID{
		tiers.Standard, tiers.StandardIA, tiers.GlacierFR, tiers.DeepArchive,
		tiers.Noncurrent(tiers.Standard), tiers.Noncurrent(tiers.StandardIA),
	}
	out := make([]testObject, 0, n)
	for i := range n {
		var key strings.Builder
		for range rng.IntN(depth + 1) {
			// Names share prefixes and sort around the slash.
			fmt.Fprintf(&key, "%s/", []string{"a", "a-b", "a.b", "a0", "b", "c c"}[min(rng.IntN(fan), rng.IntN(fan))])
		}
		fmt.Fprintf(&key, "o%d", i)
		o := testObject{Key: key.String(), Size: size(), TierID: ids[rng.IntN(len(ids))]}
		if run > 0 && rng.IntN(4) == 0 {
			continue
		}
		out = append(out, o)
	}

	return append(out, testObject{Key: "o", Size: size()})
}

func openObjects(t *testing.T, objects []testObject) *indexread.Index {
	t.Helper()
	dir := setupTestIndex(t)
	if err := buildIndexWithTiers(t, dir, objects); err != nil {
		t.Fatal(err)
	}
	idx, err := indexread.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = idx.Close() })

	return idx
}

// samplePrefixes is the root and some prefixes of either scan, sorted.
func samplePrefixes(rng *rand.Rand, n int, scans ...scan) []string {
	seen := map[string]bool{"": true}
	for _, s := range scans {
		for p := range s {
			seen[p] = true
		}
	}
	all := make([]string, 0, len(seen))
	for p := range seen {
		all = append(all, p)
	}
	slices.Sort(all)
	rng.Shuffle(len(all)-1, func(i, j int) { all[i+1], all[j+1] = all[j+1], all[i+1] })

	return all[:min(n, len(all))]
}

func tierList(m map[tiers.ID]indexread.Stats) []indexread.TierBreakdown {
	var out []indexread.TierBreakdown
	for _, info := range tiers.AllTiers() {
		s, ok := m[info.ID]
		old, okOld := m[tiers.Noncurrent(info.ID)]
		if ok || okOld {
			out = append(out, indexread.TierBreakdown{
				TierID: info.ID, TierName: info.Name,
				ObjectCount: s.ObjectCount + old.ObjectCount, Bytes: s.TotalBytes + old.TotalBytes,
				NoncurrentCount: old.ObjectCount, NoncurrentBytes: old.TotalBytes,
			})
		}
	}

	return out
}

func TestSplitSpaceMatchesAScan(t *testing.T) {
	for name, shape := range spaceShapes {
		for seed := range uint64(4) {
			t.Run(fmt.Sprintf("%s/%d", name, seed), func(t *testing.T) {
				rng := rand.New(rand.NewPCG(seed, 5))
				objects := shape(rng, int(seed%2))
				idx, s := openObjects(t, objects), scanObjects(objects)
				for _, root := range samplePrefixes(rng, 25, s) {
					for _, maxParts := range []int{0, 1, 4, 20} {
						checkSpace(t, idx, s, root, maxParts)
					}
				}
			})
		}
	}
}

func checkSpace(t *testing.T, idx *indexread.Index, s scan, root string, maxParts int) {
	t.Helper()
	pos, ok := idx.Lookup(root)
	if !ok {
		t.Fatalf("no prefix %q", root)
	}
	got, err := idx.SplitSpace(pos, maxParts)
	if err != nil {
		t.Fatalf("%q: %v", root, err)
	}
	total := s[root].stats
	split := wantSpace(s, root, maxParts)
	want := indexread.Space{Total: total, Rest: split.rest.after.stats, RestTiers: tierList(split.rest.after.tiers), MinBytes: split.minBytes}
	if total.TotalBytes == 0 {
		want = indexread.Space{Total: total, Rest: total, RestTiers: tierList(s[root].tiers)}
		split.parts = nil
	}
	if total.TotalBytes > 0 {
		want.Children = uint64(len(s[root].kids))
		if largest := s.largestKid(root); largest >= partOf(total.TotalBytes, 1000) || got.LargestChild != 0 {
			want.LargestChild = largest
		}
	}
	for _, p := range split.parts {
		at, _ := idx.Lookup(p.prefix)
		want.Parts = append(want.Parts, indexread.SpacePart{
			Pos: at, Own: p.after.stats, OwnTiers: tierList(p.after.tiers), Total: s[p.prefix].stats,
			Children: uint64(len(s[p.prefix].kids)), Direct: s[root].kids[p.prefix],
		})
	}
	if diff := gocmp.Diff(want, got, cmpopts.IgnoreUnexported(indexread.Space{}), cmpopts.EquateEmpty()); diff != "" {
		t.Fatalf("%q (-want +got):\n%s", root, diff)
	}
	sum := got.Rest
	for _, p := range got.Parts {
		sum.ObjectCount += p.Own.ObjectCount
		sum.TotalBytes += p.Own.TotalBytes
	}
	if sum != got.Total {
		t.Fatalf("%q: parts and rest add up to %+v, the prefix holds %+v", root, sum, got.Total)
	}
}

func TestSplitChangesMatchesAScan(t *testing.T) {
	for name, shape := range spaceShapes {
		for seed := range uint64(4) {
			t.Run(fmt.Sprintf("%s/%d", name, seed), func(t *testing.T) {
				rng := rand.New(rand.NewPCG(seed, 9))
				// The same seed lays both runs out alike; the later one
				// then drops and moves some.
				objectsA := shape(rand.New(rand.NewPCG(seed, 5)), 0)
				objectsB := shape(rand.New(rand.NewPCG(seed+seed%2, 5)), 1)
				a, b := openObjects(t, objectsA), openObjects(t, objectsB)
				sa, sb := scanObjects(objectsA), scanObjects(objectsB)
				for _, root := range append(samplePrefixes(rng, 25, sa, sb), "not/there/") {
					for _, maxParts := range []int{0, 1, 4, 20} {
						checkChanges(t, a, b, sa, sb, root, maxParts)
					}
				}
				checkChanges(t, a, a, sa, sa, "", 20)
			})
		}
	}
}

func checkChanges(t *testing.T, a, b *indexread.Index, sa, sb scan, root string, maxParts int) {
	t.Helper()
	got, err := indexread.SplitChanges(a, b, root, maxParts)
	if err != nil {
		t.Fatalf("%q: %v", root, err)
	}
	split := wantChanges(sa, sb, root, maxParts)
	stats := func(s scan, p string) (indexread.Stats, bool) {
		if n := s[p]; n != nil {
			return n.stats, true
		}

		return indexread.Stats{}, false
	}
	side := func(o ownScan) indexread.SideOwn {
		return indexread.SideOwn{Stats: o.stats, Tiers: tierList(o.tiers)}
	}
	want := indexread.Changes{RestBefore: side(split.rest.before), RestAfter: side(split.rest.after), MinBytes: split.minBytes}
	want.Before, want.InBefore = stats(sa, root)
	want.After, want.InAfter = stats(sb, root)
	if max(want.Before.TotalBytes, want.After.TotalBytes) == 0 {
		want.MinBytes = 0
	}
	for _, p := range split.parts {
		c := indexread.ChangePart{Prefix: p.prefix, OwnBefore: side(p.before), OwnAfter: side(p.after)}
		c.Before, c.InBefore = stats(sa, p.prefix)
		c.After, c.InAfter = stats(sb, p.prefix)
		c.Direct = strings.Count(p.prefix[len(root):], "/") == 1
		want.Parts = append(want.Parts, c)
	}
	if diff := gocmp.Diff(want, got, cmpopts.IgnoreUnexported(indexread.Changes{}), cmpopts.EquateEmpty()); diff != "" {
		t.Fatalf("%q (-want +got):\n%s", root, diff)
	}
}

// TestSplitsListOnlyWhatStandsOut pins what the splits say of shapes with
// more equal prefixes than they list.
func TestSplitsListOnlyWhatStandsOut(t *testing.T) {
	tenants := func(n int, size func(i int) uint64) []testObject {
		out := make([]testObject, 0, n)
		for i := range n {
			out = append(out, testObject{Key: fmt.Sprintf("t%04d/x", i), Size: size(i)})
		}

		return out
	}
	// Nearly equal: no two alike, none over 2% larger than another.
	even := func(i int) uint64 { return 100_000 + uint64(i*7919%2000) }
	big := func(at int, size uint64) func(int) uint64 {
		return func(i int) uint64 {
			if i == at {
				return size
			}

			return even(i)
		}
	}
	tests := []struct {
		name    string
		objects []testObject
		want    []string
	}{
		{"300 even tenants", tenants(300, even), nil},
		{"1000 even tenants", tenants(1000, even), nil},
		{"one of 6% among 1000", tenants(1000, big(7, 6_500_000)), []string{"t0007/"}},
		{"one of 3% among 1000", tenants(1000, big(7, 3_100_000)), nil},
		{"20 of 1.7% each among 1000", tenants(1000, func(i int) uint64 {
			if i < 20 {
				return 2_500_000
			}

			return even(i)
		}), twenty()},
		{"even tenants under one prefix", func() []testObject {
			out := tenants(1000, even)
			for i := range out {
				out[i].Key = "all/" + out[i].Key
			}

			return out
		}(), []string{"all/"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			idx := openObjects(t, tt.objects)
			space, err := idx.SplitSpace(0, 20)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, p := range space.Parts {
				name, err := idx.PrefixString(p.Pos)
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, name)
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("space (-want +got):\n%s", diff)
			}
			// Everything new: the changes are the space.
			empty := openObjects(t, []testObject{{Key: "x", Size: 0}})
			changes, err := indexread.SplitChanges(empty, idx, "", 20)
			if err != nil {
				t.Fatal(err)
			}
			got = nil
			for _, p := range changes.Parts {
				got = append(got, p.Prefix)
			}
			if diff := gocmp.Diff(tt.want, got); diff != "" {
				t.Errorf("changes (-want +got):\n%s", diff)
			}
		})
	}
}

func twenty() []string {
	out := make([]string, 20)
	for i := range out {
		out[i] = fmt.Sprintf("t%04d/", i)
	}

	return out
}

// TestSplitCostFollowsTheCut: a split reads the blocks that can hold a
// part, not a wide prefix's children.
func TestSplitCostFollowsTheCut(t *testing.T) {
	const children = 40_000
	objects := make([]testObject, children)
	grown := make([]testObject, children)
	for i := range objects {
		objects[i] = testObject{Key: fmt.Sprintf("wide/c%05d/x", i), Size: 1 << 10}
		if i%10_000 == 0 {
			objects[i].Size = 1 << 30
		}
		grown[i] = objects[i]
		if i%20_000 == 0 {
			grown[i].Size *= 3
		}
	}
	idx, after := openObjects(t, objects), openObjects(t, grown)
	space, err := idx.SplitSpace(0, 20)
	if err != nil {
		t.Fatal(err)
	}
	changes, err := indexread.SplitChanges(idx, after, "", 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(space.Parts) != 4 || len(changes.Parts) != 2 {
		t.Fatalf("%d parts and %d changes, want 4 and 2", len(space.Parts), len(changes.Parts))
	}
	for what, w := range map[string]indexread.Work{"space": space.Work(), "changes": changes.Work()} {
		if w.Opened > 20 || w.Rows > children/50 || w.Bounds > children/20 {
			t.Errorf("%s: %+v for %d children", what, w, children)
		}
	}
}

// TestSplitChangesKeepsEveryLargeChange: a prefix whose own bytes moved
// by 5% of all that moved is listed, however many others changed.
func TestSplitChangesKeepsEveryLargeChange(t *testing.T) {
	for seed := range uint64(30) {
		rng := rand.New(rand.NewPCG(seed, 77))
		a, b := make([]testObject, 0, 400), make([]testObject, 0, 400)
		var moved uint64
		deltas := map[string]uint64{}
		for i := range 400 {
			by := rng.Uint64N(1000) << rng.UintN(12)
			key := fmt.Sprintf("t%03d/", i)
			small, large := testObject{Key: key + "x", Size: 1 << 22}, testObject{Key: key + "x", Size: 1<<22 + by}
			if rng.IntN(2) == 0 {
				small, large = large, small
			}
			a, b = append(a, small), append(b, large)
			deltas[key] = by
			moved += by
		}
		got, err := indexread.SplitChanges(openObjects(t, a), openObjects(t, b), "", 20)
		if err != nil {
			t.Fatal(err)
		}
		size := max(got.Before.TotalBytes, got.After.TotalBytes)
		listed := map[string]bool{}
		for _, p := range got.Parts {
			listed[p.Prefix] = true
		}
		for key, by := range deltas {
			if by >= partOf(moved, 20) && by >= partOf(size, 1000) && !listed[key] {
				t.Errorf("seed %d: %s moved %d of %d and isn't listed", seed, key, by, moved)
			}
		}
	}
}
