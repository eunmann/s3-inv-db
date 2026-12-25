package indexread_test

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/indexread"
)

// TestMatchPrefix checks every match against a scan of the prefixes, for
// names that sort around the slash and ones cut anywhere.
func TestMatchPrefix(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	parts := []string{"", "a", "a-b", "a.b", "a0", "ab", "b", "é"}
	keys := make([]string, 0, 300)
	prefixes := map[string]bool{"": true}
	for range 300 {
		var b strings.Builder
		for range 1 + rng.IntN(3) {
			b.WriteString(parts[rng.IntN(len(parts))] + "/")
			prefixes[b.String()] = true
		}
		keys = append(keys, b.String()+"x")
	}
	slices.Sort(keys)
	idx, err := indexread.Open(setupIndexFromKeys(t, slices.Compact(keys)).IndexDir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	typed := []string{"", "a", "a/", "a/a", "a/a/zz", "a-", "a/a/a", "zz/a/", "/", "//a", "é", "\xc3"}
	typed = slices.Grow(typed, len(prefixes))
	for p := range prefixes {
		typed = append(typed, p[:rng.IntN(len(p)+1)])
	}
	for _, in := range typed {
		parent := in
		for !prefixes[parent] {
			parent = parent[:strings.LastIndexByte(strings.TrimSuffix(parent, "/"), '/')+1]
		}
		if !strings.HasSuffix(parent, "/") {
			parent = parent[:strings.LastIndexByte(parent, '/')+1]
		}
		start, _, _ := strings.Cut(in[len(parent):], "/")
		var want []string
		for p := range prefixes {
			if rest, ok := strings.CutPrefix(p, parent); ok && strings.Count(rest, "/") == 1 && strings.HasPrefix(strings.TrimSuffix(rest, "/"), start) {
				want = append(want, p)
			}
		}
		slices.Sort(want)
		got, err := idx.MatchPrefix(in, 3)
		if err != nil {
			t.Fatal(err)
		}
		if got.Parent != parent || got.Start != start || got.Total != uint64(len(want)) || !slices.Equal(got.Prefixes, want[:min(3, len(want))]) {
			t.Errorf("%q: %+v, want %d under %q starting %q: %q", in, got, len(want), parent, start, want)
		}
	}
}
