package format

// Above a depth's blocks sit levels of bounds, each word covering up to
// blockFanout words of the level below, up to a level of at most
// blockFanout words: a search for a depth's large rows reads down from
// there instead of reading every block's bounds. A depth of at most
// blockFanout blocks has none.

// blockFanout is the bounds one word of a level covers.
const (
	blockFanoutBits = 6
	blockFanout     = 1 << blockFanoutBits
)

// blockCount is the blocks a depth's rows take.
func blockCount(rows uint64) uint64 { return (rows + DepthBlockSize - 1) / DepthBlockSize }

// blockLevelSizes returns the words of each level above a depth's
// blocks, from the lowest.
func blockLevelSizes(blocks uint64) []uint64 {
	var sizes []uint64
	for n := blocks; n > blockFanout; {
		n = (n + blockFanout - 1) / blockFanout
		sizes = append(sizes, n)
	}

	return sizes
}

// blockLevelWords is the words the levels above a depth's blocks take.
func blockLevelWords(blocks uint64) uint64 {
	var words uint64
	for _, n := range blockLevelSizes(blocks) {
		words += n
	}

	return words
}

// mergePackedBounds returns bounds that hold everything a and b do. A
// code's value grows with the code, so it compares the codes.
func mergePackedBounds(a, b uint64) uint64 {
	const lane = 1<<boundCodeBits - 1
	lo := func(sh uint) uint64 { return min(a>>sh&lane, b>>sh&lane) << sh }
	hi := func(sh uint) uint64 { return max(a>>sh&lane, b>>sh&lane) << sh }

	return lo(0) | hi(boundCodeBits) | lo(2*boundCodeBits) | hi(3*boundCodeBits)
}

// blockLevelsBuilder collects the levels above every depth's blocks
// while the blocks stream out, depth by depth. It holds one word per
// blockFanout blocks (4096 rows): 2 MiB per billion rows.
type blockLevelsBuilder struct {
	words []uint64 // the finished depths' levels
	open  []uint64 // the open depth's lowest level
	n     uint64   // its blocks so far
}

func (b *blockLevelsBuilder) add(packed uint64) {
	if b.n%blockFanout == 0 {
		b.open = append(b.open, packed)
	} else {
		last := len(b.open) - 1
		b.open[last] = mergePackedBounds(b.open[last], packed)
	}
	b.n++
}

// addRange adds n blocks after those added, given the merged bounds of
// each run of them that shares a word of the lowest level.
func (b *blockLevelsBuilder) addRange(runs []uint64, n uint64) {
	for i, packed := range runs {
		if i == 0 && b.n%blockFanout != 0 {
			last := len(b.open) - 1
			b.open[last] = mergePackedBounds(b.open[last], packed)

			continue
		}
		b.open = append(b.open, packed)
	}
	b.n += n
}

// endDepth builds the open depth's levels and starts the next depth.
func (b *blockLevelsBuilder) endDepth() {
	if b.n > blockFanout {
		b.words = append(b.words, b.open...)
		for level := b.open; len(level) > blockFanout; {
			up := make([]uint64, 0, (len(level)+blockFanout-1)/blockFanout)
			for i, packed := range level {
				if i%blockFanout == 0 {
					up = append(up, packed)
				} else {
					up[len(up)-1] = mergePackedBounds(up[len(up)-1], packed)
				}
			}
			b.words = append(b.words, up...)
			level = up
		}
	}
	b.open, b.n = b.open[:0], 0
}

// BlocksWithBytes appends to dst the runs of rows, one per depth block,
// that may hold a row of at least minBytes among span, rows of one
// depth. A block it returns whole holds a row within the bounds'
// rounding (0.1%) of minBytes; one the span covers only partly may owe
// its bounds to rows outside it. The search reads down the levels above
// the blocks, so it costs O(log span + the runs returned), at most
// blockFanout bounds each. It returns the bounds read.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (d *DepthIndex) BlocksWithBytes(dst []Span, depth uint32, span Span, minBytes uint64) ([]Span, int) {
	blocks := d.SpanBlocks(depth, span)
	if blocks.n == 0 {
		return dst, 0
	}
	s := blockSearch{
		d: d, blocks: blocks, minCode: uint64(boundCodeUp(minBytes)), dst: dst,
		lo: blocks.base - d.blockBase[depth],
	}
	s.hi = s.lo + blocks.n - 1
	s.level = append(s.levels[:0], d.blockBase[depth])
	s.level = append(s.level, d.levelBase[depth]...)
	// Start at the lowest level whose words over the span are few.
	l := 0
	for l+1 < len(s.level) && s.hi>>(blockFanoutBits*l)-s.lo>>(blockFanoutBits*l) >= blockFanout {
		l++
	}
	s.walk(l, s.lo>>(blockFanoutBits*l), s.hi>>(blockFanoutBits*l))

	return s.dst, s.read
}

// maxBlockLevels is the most levels a depth of 2^64 rows has, its
// blocks included.
const maxBlockLevels = (64 + blockFanoutBits - 1) / blockFanoutBits

// blockSearch is one BlocksWithBytes: lo and hi are the span's first and
// last blocks, numbered from the depth's first, and level the index of
// each level's first word.
type blockSearch struct {
	d       *DepthIndex
	blocks  SpanBlocks
	dst     []Span
	level   []uint64
	levels  [maxBlockLevels]uint64
	lo, hi  uint64
	read    int
	minCode uint64
}

// walk visits words [first, last] of level l, those within the span.
func (s *blockSearch) walk(l int, first, last uint64) {
	for i := first; i <= last; i++ {
		s.read++
		// The codes order as the values do, and a maximum rounds up, so
		// a block with such a row has at least minBytes' own code.
		if s.d.blocks.UnsafeGetU64(s.level[l]+i)>>(3*boundCodeBits) < s.minCode {
			continue
		}
		if l == 0 {
			s.dst = append(s.dst, s.blocks.Entries(i-s.lo))

			continue
		}
		shift := blockFanoutBits * (l - 1)
		s.walk(l-1, max(i<<blockFanoutBits, s.lo>>shift), min(i<<blockFanoutBits|(blockFanout-1), s.hi>>shift))
	}
}
