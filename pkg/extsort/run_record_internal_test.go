package extsort

import (
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

// randomSortedRows returns n rows with distinct prefixes in order, many
// sharing long prefixes, tier mixes from none to all tiers, and values
// up to the full uint64 range.
func randomSortedRows(rng *rand.Rand, n int) []PrefixRow {
	segs := []string{"a", "ab", "b", "data", "2024", "x-y", "émoji", "", "very-long-segment-name-0123456789"}
	seen := map[string]bool{}
	var prefixes []string
	for len(prefixes) < n {
		var sb strings.Builder
		for range rng.IntN(6) {
			sb.WriteString(segs[rng.IntN(len(segs))])
			sb.WriteByte('/')
		}
		if p := sb.String(); !seen[p] {
			seen[p] = true
			prefixes = append(prefixes, p)
		}
	}
	slices.Sort(prefixes)
	rows := make([]PrefixRow, n)
	for i, p := range prefixes {
		r := &rows[i]
		r.Prefix, r.Depth = p, uint16(strings.Count(p, "/"))
		slots := tiers.NumTiers // half the rows have noncurrent versions
		if rng.IntN(2) == 0 {
			slots = tiers.NumSlots
		}
		for t := range slots {
			if rng.IntN(3) != 0 {
				continue
			}
			switch rng.IntN(4) {
			case 0:
				r.AddTier(t, 1, 0) // zero-byte objects
			case 1:
				r.AddTier(t, math.MaxUint64/64, math.MaxUint64/64)
			default:
				r.AddTier(t, rng.Uint64N(1000)+1, rng.Uint64N(1<<40))
			}
		}
	}

	return rows
}

// TestSharedPrefixLen: the word-at-a-time common prefix matches a byte
// loop for a difference at every position of the first and later
// words, either string shorter, and equal strings.
func TestSharedPrefixLen(t *testing.T) {
	naive := func(a, b string) int {
		i := 0
		for i < min(len(a), len(b)) && a[i] == b[i] {
			i++
		}

		return i
	}
	base := "data/2024/01/02/very-long-segment-name-0123456789/"
	for n := range len(base) + 1 {
		a := base[:n]
		for _, b := range []string{base, base[:n], base[:n/2]} {
			if got, want := sharedPrefixLen(a, b), naive(a, b); got != want {
				t.Errorf("sharedPrefixLen(%q, %q) = %d, want %d", a, b, got, want)
			}
		}
		for i := range n {
			b := []byte(a)
			b[i] ^= 0x80
			if got := sharedPrefixLen(a, string(b)); got != i {
				t.Errorf("difference at %d of %q: sharedPrefixLen = %d", i, a, got)
			}
		}
	}
}

// TestRunRecordRejectsCorruption: truncated records and impossible
// fields are errors, never rows.
func TestRunRecordRejectsCorruption(t *testing.T) {
	rows := randomSortedRows(rand.New(rand.NewPCG(3, 4)), 2)
	first := encodeRunRecord(nil, "", &rows[0])
	cases := map[string][]byte{
		"truncated":      first[:len(first)-1],
		"shared_too_far": {5, 0, 0, 0},
		"no_class":       {0, 0, 0, 0},
		"class_too_high": append([]byte{0, 0, 0}, binary.AppendUvarint(nil, 1<<tiers.NumTiers)...),
		"depth_too_deep": append([]byte{0, 0}, binary.AppendUvarint(nil, (math.MaxUint16+1)<<1)...),
		"old_over_count": {0, 0, 1, 1, 1, 2, 5, 5},
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			var row PrefixRow
			_, err := decodeRunRecord(data, "", &prefixArena{}, &row)
			if err == nil || errors.Is(err, io.EOF) {
				t.Fatalf("decode = %v, want a corruption error", err)
			}
			if !errors.Is(err, errRunRecordCorrupt) || strings.Contains(err.Error(), "%!") {
				t.Fatalf("decode = %q, want a well-formed corruption error", err)
			}
		})
	}
}

// encodeRunRecord appends row's record, front-coded against prev, to dst.
func encodeRunRecord(dst []byte, prev string, row *PrefixRow) []byte {
	shared := sharedPrefixLen(prev, row.Prefix)

	return encodeRunRecordShared(dst, shared, row.Prefix[shared:], row)
}

// runRecordStream is rows' records, each front-coded against the one
// before, and where each record ends.
type runRecordStream struct {
	data []byte
	ends []int
}

func encodeRunRecords(rows []PrefixRow) runRecordStream {
	var s runRecordStream
	prev := ""
	for i := range rows {
		s.data = encodeRunRecord(s.data, prev, &rows[i])
		s.ends, prev = append(s.ends, len(s.data)), rows[i].Prefix
	}

	return s
}

// diffRows is cmp.Diff for long row lists, computed only when they
// differ.
func diffRows(want, got []PrefixRow) string {
	if slices.EqualFunc(want, got, sameRow) {
		return ""
	}

	return cmp.Diff(want, got, cmpopts.EquateEmpty())
}
