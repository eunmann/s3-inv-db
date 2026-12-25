package handlers

import (
	"strconv"
	"time"

	"github.com/eunmann/s3-inv-db/internal/templates"
)

const (
	dayLayout     = "2 Jan"
	dayYearLayout = "2 Jan 2006"
	timeLayout    = " 15:04"
)

// oldRunDays is the age past which a run is marked old: a weekly
// inventory's newest is never older.
const oldRunDays = 8

// runTime parses a run folder's name; false when it isn't a timestamp.
func runTime(run string) (time.Time, bool) {
	for _, layout := range []string{"2006-01-02T15-04-05Z", "2006-01-02T15-04Z"} {
		if t, err := time.Parse(layout, run); err == nil {
			return t, true
		}
	}

	return time.Time{}, false
}

// runDates names one configuration's runs by date, with the time only
// where two share a day.
type runDates struct {
	perDay map[string]int
	now    time.Time
}

func newRunDates(now time.Time, runs []string) runDates {
	d := runDates{perDay: map[string]int{}, now: now}
	for _, r := range runs {
		if t, ok := runTime(r); ok {
			d.perDay[t.Format(time.DateOnly)]++
		}
	}

	return d
}

func (d runDates) format(run, layout string) string {
	t, ok := runTime(run)
	if !ok {
		return run
	}
	if d.perDay[t.Format(time.DateOnly)] > 1 {
		layout += timeLayout
	}

	return t.Format(layout)
}

// long is "24 Dec 2026"; a name that isn't a timestamp stays as it is.
func (d runDates) long(run string) string { return d.format(run, dayYearLayout) }

// short is long without this year.
func (d runDates) short(run string) string {
	if t, ok := runTime(run); ok && t.Year() == d.now.UTC().Year() {
		return d.format(run, dayLayout)
	}

	return d.long(run)
}

// runAge is how many days ago a run was taken: "today", "3 days ago";
// empty for a name that isn't a timestamp. Old is set past oldRunDays.
type runAge struct {
	Text string
	Old  bool
}

func ageOf(run string, now time.Time) runAge {
	t, ok := runTime(run)
	if !ok {
		return runAge{}
	}
	const day = 24 * time.Hour
	days := int(now.UTC().Truncate(day).Sub(t.Truncate(day)) / day)
	switch {
	case days <= 0:
		return runAge{Text: "today"}
	case days == 1:
		return runAge{Text: "yesterday"}
	case days > oldRunDays:
		return runAge{Text: templates.Plural(days, "day old", "days old"), Old: true}
	}

	return runAge{Text: strconv.Itoa(days) + " days ago"}
}
