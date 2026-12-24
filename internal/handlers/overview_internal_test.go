package handlers

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/templates"
)

func loadedRow(source, name string, cost, objects uint64) OverviewRow {
	return OverviewRow{SourceBucket: source, Name: name, Loaded: &RunView{Figures: &RunFigures{Objects: objects, Bytes: objects, CostMicro: cost, CostKnown: true}}}
}

// TestSumOverview: a bucket with several inventories counts once, by the
// one with most objects, and the total's change adds only what has a run
// to compare with.
func TestSumOverview(t *testing.T) {
	rows := []OverviewRow{loadedRow("a", "part", 70, 7), loadedRow("a", "all", 90, 9), loadedRow("b", "all", 10, 1), {SourceBucket: "c", Name: "new"}, loadedRow("", "mine", 5, 5)}
	rows[1].before = &RunFigures{Objects: 4, Bytes: 4, CostMicro: 40, CostKnown: true}
	total := sumOverview(rows)
	if total.Objects != 15 || total.CostMicro != 105 || !total.CostKnown {
		t.Errorf("total %+v, want 15 objects for 105", total.RunFigures)
	}
	if total.Change == nil || total.Change.Size.By != 5 || total.Change.Cost.By != 50 {
		t.Errorf("change %+v, want 5 bytes and 50", total.Change)
	}
	if got := sumOverview(rows[3:4]); got != nil {
		t.Errorf("a total of nothing loaded: %+v", got)
	}
	unpriced := loadedRow("d", "x", 0, 2)
	unpriced.Loaded.Figures.CostKnown = false
	if total := sumOverview(slices.Concat(rows, []OverviewRow{unpriced})); total.NoCost != 1 || total.CostMicro != 105 || total.Bytes != 17 {
		t.Errorf("with an inventory of unknown cost: %+v, want 105 without one", total)
	}
}

func TestSortOverview(t *testing.T) {
	rows := []OverviewRow{{SourceBucket: "b"}, loadedRow("cheap", "", 1, 9), {SourceBucket: "a"}, loadedRow("even", "", 5, 2), loadedRow("dear", "", 5, 3)}
	sortOverview(rows)
	got := make([]string, 0, len(rows))
	for _, r := range rows {
		got = append(got, r.SourceBucket)
	}
	if want := "dear even cheap a b"; strings.Join(got, " ") != want {
		t.Errorf("order %v, want %s", got, want)
	}
}

// TestMarkBig: the changes of at least a quarter of the largest stand
// out, unless that is most of them.
func TestMarkBig(t *testing.T) {
	for _, tc := range []struct {
		by   []uint64
		want string
	}{
		{nil, ""},
		{[]uint64{0, 0}, "--"},
		{[]uint64{100, 25, 24, 0}, "xx--"},
		{[]uint64{9, 9, 9}, "xxx"},
		{[]uint64{9, 9, 9, 9, 1, 1, 1, 1}, "--------"},
		{[]uint64{9, 9, 9, 9, 1, 1, 1, 1, 1, 1, 1, 1}, "xxxx--------"},
	} {
		column := make([]*templates.Change, len(tc.by))
		for i, by := range tc.by {
			column[i] = &templates.Change{By: by}
		}
		markBig(column)
		var marks strings.Builder
		for _, c := range column {
			if c.Big {
				marks.WriteByte('x')
			} else {
				marks.WriteByte('-')
			}
		}
		got := marks.String()
		if got != tc.want {
			t.Errorf("%v: %s, want %s", tc.by, got, tc.want)
		}
	}
}

func TestChangeSince_UnknownCost(t *testing.T) {
	known, unknown := RunFigures{CostMicro: 1, CostKnown: true}, RunFigures{CostMicro: 5}
	if c := changeSince(&known, &unknown); c.Cost.Moved.Short != "" {
		t.Errorf("a cost change of %q from a cost that isn't known", c.Cost.Moved.Short)
	}
}

func TestRunDates(t *testing.T) {
	now := time.Date(2026, 10, 27, 1, 0, 0, 0, time.UTC)
	d := newRunDates(now, []string{"2026-10-25T20-50Z", "2026-10-25T03-00-07Z", "2026-10-24T03-00Z", "2025-12-31T23-00Z", "custom"})
	for run, want := range map[string][2]string{
		"2026-10-25T20-50Z":    {"25 Oct 2026 20:50", "25 Oct 20:50"},
		"2026-10-25T03-00-07Z": {"25 Oct 2026 03:00", "25 Oct 03:00"},
		"2026-10-24T03-00Z":    {"24 Oct 2026", "24 Oct"},
		"2025-12-31T23-00Z":    {"31 Dec 2025", "31 Dec 2025"},
		"custom":               {"custom", "custom"},
	} {
		if got := [2]string{d.long(run), d.short(run)}; got != want {
			t.Errorf("%s = %q, want %q", run, got, want)
		}
	}
	for run, want := range map[string]runAge{
		"2026-10-27T00-00Z": {Text: "today"},
		"2026-10-28T00-00Z": {Text: "today"},
		"2026-10-26T23-59Z": {Text: "yesterday"},
		"2026-10-19T03-00Z": {Text: "8 days ago"},
		"2026-10-18T03-00Z": {Text: "9 days old", Old: true},
		"custom":            {},
	} {
		if got := ageOf(run, now); got != want {
			t.Errorf("age of %s = %+v, want %+v", run, got, want)
		}
	}
}
