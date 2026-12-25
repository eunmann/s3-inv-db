package indexread

import (
	"fmt"
	"sort"
	"strings"
)

// Matches are the prefixes an unknown one may have meant: the children of
// Parent, its nearest ancestor in the index, whose names start with Start.
type Matches struct {
	Parent, Start string
	// Prefixes are the first of Total, in key order.
	Prefixes []string
	Total    uint64
}

// MatchPrefix finds what typed, the start of a prefix, may continue as: up
// to limit children, by binary search over the parent's.
func (idx *Index) MatchPrefix(typed string, limit int) (Matches, error) {
	parent := typed[:strings.LastIndexByte(typed, '/')+1]
	pos, ok := idx.Lookup(parent)
	for !ok && parent != "" {
		parent = parent[:strings.LastIndexByte(parent[:len(parent)-1], '/')+1]
		pos, ok = idx.Lookup(parent)
	}
	start, _, _ := strings.Cut(typed[len(parent):], "/")
	m := Matches{Parent: parent, Start: start}
	if !ok {
		return m, nil
	}
	span, err := idx.DescendantSpan(pos, 1)
	if err != nil {
		return m, fmt.Errorf("children: %w", err)
	}
	n := int(span.Len())
	name := func(i int) string { return idx.ChildSegment(idx.SpanPosition(span, uint64(i))) }
	// Names sort with their slash, as S3 lists keys.
	first := sort.Search(n, func(i int) bool { return name(i)+"/" >= start })
	count := sort.Search(n-first, func(i int) bool { return !strings.HasPrefix(name(first+i), start) })
	m.Total = uint64(count)
	for i := range min(count, limit) {
		m.Prefixes = append(m.Prefixes, parent+name(first+i)+"/")
	}

	return m, nil
}
