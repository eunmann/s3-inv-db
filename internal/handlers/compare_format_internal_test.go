package handlers

import (
	"testing"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/templates"
)

func TestRelativeChange(t *testing.T) {
	for _, tc := range []struct {
		want          string
		before, after uint64
	}{
		{"", 0, 100},
		{"", 0, 0},
		{"", 100, 100},
		{"+20%", 100, 120},
		{"−50%", 200, 100},
		{"+<1%", 100000, 100001},
		{"−<1%", 100000, 99999},
		{"+1%", 200, 201},
		{"−1%", 200, 199},
		{"+<1%", 1000, 1004},
		{"−99%", 100, 1},
		{"<−99%", 1000, 1},
		{"−100%", 1000, 0},
		{"+999%", 100, 1099},
		{"×11", 100, 1100},
		{"×93.7K", 1, 93_662},
	} {
		if got := relativeChange(tc.before, tc.after); got != tc.want {
			t.Errorf("relativeChange(%d, %d) = %q, want %q", tc.before, tc.after, got, tc.want)
		}
	}
}

// TestCompareMetric: a side's number is missing only when its run lacks
// the prefix; a prefix both runs have is neither new nor gone, whatever
// its size.
func TestCompareMetric(t *testing.T) {
	type want struct {
		before, after, delta, change string
		sign                         int
	}
	for _, tc := range []struct {
		name          string
		before, after uint64
		inA, inB      bool
		want          want
	}{
		{"grew", 100, 120, true, true, want{"100", "120", "+20", "+20%", 1}},
		{"shrank", 100, 80, true, true, want{"100", "80", "−20", "−20%", -1}},
		{"unchanged", 5, 5, true, true, want{"5", "5", "0", "", 0}},
		{"emptied", 50, 0, true, true, want{"50", "0", "−50", "−100%", -1}},
		{"filled", 0, 50, true, true, want{"0", "50", "+50", "", 1}},
		{"new", 0, 50, false, true, want{"—", "50", "+50", "new", 1}},
		{"new and empty", 0, 0, false, true, want{"—", "0", "0", "new", 0}},
		{"gone", 50, 0, true, false, want{"50", "—", "−50", "gone", -1}},
	} {
		m := compareMetric(tc.before, tc.after, tc.inA, tc.inB, templates.Count)
		if got := (want{m.Before.Short, m.After.Short, m.Delta.Moved.Short, m.Change, m.Delta.Sign}); got != tc.want {
			t.Errorf("%s: %+v, want %+v", tc.name, got, tc.want)
		}
	}
	if m := compareMetric(1_000, 1_501_234, true, true, templates.Count); m.Delta.Moved.Exact != "+1,500,234" {
		t.Errorf("exact delta = %q", m.Delta.Moved.Exact)
	}
}

func TestCompareCostMetric_UnpricedSideHasNoChange(t *testing.T) {
	m := compareCostMetric(0, 2_000_000, true, true, false, true)
	if m.Before.Short != notPriced || m.After.Short != "$2.00" || m.Delta.Moved.Short != "" || m.Change != "" || m.Delta.Sign != 0 {
		t.Errorf("unpriced before: %+v", m)
	}
	m = compareCostMetric(0, 2_000_000, false, true, false, true)
	if m.Before.Short != missingValueGlyph || m.Delta.Moved.Short != "+$2.00" || m.Change != "new" {
		t.Errorf("new prefix: %+v", m)
	}
}

func TestBuildCompareChildView_StatusSaysWhichSideIsMissing(t *testing.T) {
	for status, want := range map[inventory.CompareStatus][2]string{
		inventory.CompareAdded:   {"—", "0"},
		inventory.CompareRemoved: {"0", "—"},
		inventory.CompareChanged: {"0", "0"},
	} {
		v := buildCompareChildView(&inventory.CompareChild{Segment: "x", Status: status})
		if got := [2]string{v.Objects.Before.Short, v.Objects.After.Short}; got != want {
			t.Errorf("%s: objects %v, want %v", status, got, want)
		}
	}
}
