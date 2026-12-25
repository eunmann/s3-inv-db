package handlers

import (
	"cmp"
	"context"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
)

// OverviewData is the overview page: one row per inventory, the most
// expensive first.
type OverviewData struct {
	// Total is nil when no run is loaded.
	Total    *OverviewTotal
	Notice   *ListingNotice
	Title    string
	Scope    string
	S3Source string
	Disk     string
	ListedAt time.Time
	Rows     []OverviewRow

	HasDiscovery bool
}

// OverviewTotal sums each bucket's newest loaded run.
type OverviewTotal struct {
	RunFigures

	// Change sums the change of the rows with an earlier run; nil when
	// none has one.
	Change *RunChange
	// NoCost is how many inventories the cost leaves out: theirs isn't
	// known.
	NoCost int
}

// OverviewRow is one inventory: its newest loaded run's figures and what
// becomes of its newest run when that is another.
type OverviewRow struct {
	// Loaded is nil when no run is loaded.
	Loaded *RunView
	// Change compares Loaded with the run before it, nil when there is
	// none.
	Change *RunChange
	// Next is a run being loaded, else the newest run when it isn't
	// loaded.
	Next         *RunView
	SourceBucket string
	Name         string
	// ListError is why S3 couldn't list the inventory's runs.
	ListError  string
	BrowseHref string
	RunsHref   string
	Age        runAge
	Runs       int
	before     *RunFigures // what Change is since
}

// DomID is the inventory's id made safe for HTML ids.
func (r OverviewRow) DomID() string { return "ov-" + domID(r.SourceBucket+"/"+r.Name) }

// Overview renders the overview page, or just its content for its own
// refresh.
func (h *Handlers) Overview(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	data := OverviewData{Title: "Overview", S3Source: h.s3SourceURI, HasDiscovery: h.discovery.Enabled(), Disk: h.diskLine()}
	views, listing := h.knownRuns(ctx)
	configs, failed := h.groupRuns(ctx, views)
	data.ListedAt = listing.At
	if data.HasDiscovery {
		data.Notice = listingNotice(listing, failed)
	}
	now := time.Now()
	for i := range configs {
		data.Rows = append(data.Rows, h.overviewRow(ctx, &configs[i], now))
	}
	data.Rows = append(data.Rows, h.registeredRows()...)
	sortOverview(data.Rows)
	markBigChanges(data.Rows)
	data.Total = sumOverview(data.Rows)
	data.Scope = overviewScope(data.Rows)

	if wantsHTMXPartial(r) {
		h.renderHTMLPartial(w, r, "overview.html", "render overview", data)

		return
	}
	h.renderHTML(w, r, "overview.html", "render overview page", data)
}

func (h *Handlers) overviewRow(ctx context.Context, c *configRuns, now time.Time) OverviewRow {
	row := OverviewRow{
		SourceBucket: c.SourceBucket, Name: c.Name, ListError: c.ListError,
		RunsHref: runsHref(h.base, c.id()), Runs: len(c.Runs),
	}
	loaded := c.newestLoaded()
	if loaded >= 0 {
		row.Loaded = &c.Runs[loaded]
		row.BrowseHref = h.base.BrowseLink(templates.BrowseView{Inventory: c.id()}, "")
		row.Age = ageOf(row.Loaded.Run, now)
		if prev := c.since(loaded); prev != nil {
			row.before = prev.Figures
			row.Change = new(changeSince(prev.Figures, row.Loaded.Figures))
		}
	}
	if i := slices.IndexFunc(c.Runs, func(r RunView) bool { return r.Busy() }); i >= 0 {
		row.Next = &c.Runs[i]
	} else if i := slices.IndexFunc(c.Runs, func(r RunView) bool { return !r.Gone || r.State.IsLoaded() }); i >= 0 && !c.Runs[i].State.IsLoaded() {
		row.Next = &c.Runs[i]
		h.addFit(ctx, row.Next)
	}

	return row
}

// registeredRows are the loaded indexes registered by hand, which belong
// to no inventory.
func (h *Handlers) registeredRows() []OverviewRow {
	var rows []OverviewRow
	infos := h.manager.List()
	for i := range infos {
		if infos[i].ID.Split().OK || infos[i].State != inventory.StateLoaded {
			continue
		}
		run := h.runView(inventory.MergedInventory{State: infos[i].State, Totals: infos[i].Totals}, nil)
		if run.Figures == nil {
			continue
		}
		rows = append(rows, OverviewRow{
			Name: infos[i].Name, Loaded: &run,
			BrowseHref: h.base.BrowseLink(templates.BrowseView{Inventory: string(infos[i].ID)}, ""),
		})
	}

	return rows
}

// sortOverview puts the most expensive inventory first, then the largest,
// and those with no run loaded last, by name.
func sortOverview(rows []OverviewRow) {
	slices.SortStableFunc(rows, func(a, b OverviewRow) int {
		if (a.Loaded == nil) != (b.Loaded == nil) {
			if a.Loaded == nil {
				return 1
			}

			return -1
		}
		if a.Loaded != nil {
			x, y := a.Loaded.Figures, b.Loaded.Figures
			if c := cmp.Or(cmp.Compare(y.CostMicro, x.CostMicro), cmp.Compare(y.Bytes, x.Bytes)); c != 0 {
				return c
			}
		}

		return cmp.Or(strings.Compare(a.SourceBucket, b.SourceBucket), strings.Compare(a.Name, b.Name))
	})
}

// markBigChanges fills the cells of the largest changes of each column.
func markBigChanges(rows []OverviewRow) {
	var cost, size []*templates.Change
	for i := range rows {
		if c := rows[i].Change; c != nil {
			cost, size = append(cost, &c.Cost), append(size, &c.Size)
		}
	}
	markBig(cost)
	markBig(size)
}

// markBig marks the changes of a column at least a quarter of its
// largest, or none when that is most of a longer column: marked
// everywhere, nothing stands out.
func markBig(column []*templates.Change) {
	var largest uint64
	for _, c := range column {
		largest = max(largest, c.By)
	}
	var big []*templates.Change
	for _, c := range column {
		if c.By > 0 && c.By >= largest/4 {
			big = append(big, c)
		}
	}
	if len(big) > max(3, len(column)/3) {
		return
	}
	for _, c := range big {
		c.Big = true
	}
}

// countedRows are the rows the total adds up: of a bucket with several
// inventories, which may list the same objects, only the one with the
// most.
func countedRows(rows []OverviewRow) []*OverviewRow {
	largest := map[string]*OverviewRow{}
	var out []*OverviewRow
	for i := range rows {
		r := &rows[i]
		switch cur := largest[r.SourceBucket]; {
		case r.Loaded == nil:
		case r.SourceBucket == "":
			out = append(out, r)
		case cur == nil || r.Loaded.Figures.Objects > cur.Loaded.Figures.Objects:
			largest[r.SourceBucket] = r
		}
	}
	for _, r := range largest {
		out = append(out, r)
	}

	return out
}

func sumOverview(rows []OverviewRow) *OverviewTotal {
	counted := countedRows(rows)
	if len(counted) == 0 {
		return nil
	}
	t := &OverviewTotal{}
	var costs []*RunFigures
	var before, after RunFigures
	compared := false
	for _, r := range counted {
		f := r.Loaded.Figures
		known := f.CostKnown && !f.NoClasses
		if !known {
			t.NoCost++
		}
		addFigures(&t.RunFigures, f, known)
		costs = append(costs, f, r.before)
		if r.before != nil {
			compared = true
			known = known && r.before.CostKnown && !r.before.NoClasses
			addFigures(&before, r.before, known)
			addFigures(&after, f, known)
		}
	}
	if compared {
		t.Change = new(changeSince(&before, &after))
	}

	t.Unpriced = unpricedIn(costs...)

	return t
}

// addFigures adds o to f, its cost only withCost.
func addFigures(f, o *RunFigures, withCost bool) {
	f.Objects += o.Objects
	f.Bytes += o.Bytes
	if withCost {
		f.CostMicro += o.CostMicro
		f.CostKnown = true
	}
}

// overviewScope is what the page counts: "4 buckets, 5 inventories, 3
// with no run loaded".
func overviewScope(rows []OverviewRow) string {
	buckets := map[string]int{}
	none, shared := 0, false
	for i := range rows {
		r := &rows[i]
		if r.Loaded == nil {
			none++
		}
		if r.SourceBucket == "" {
			continue
		}
		loaded := buckets[r.SourceBucket]
		if r.Loaded != nil {
			loaded++
		}
		buckets[r.SourceBucket] = loaded
		shared = shared || loaded > 1
	}
	scope := templates.Plural(len(buckets), "bucket", "buckets") + ", " + templates.Plural(len(rows), "inventory", "inventories")
	if none > 0 {
		scope += ", " + humanfmt.Grouped(uint64(none)) + " with no run loaded"
	}
	if shared {
		scope += "; a bucket with several is counted once"
	}

	return scope
}

// diskLine says how much disk the indexes use, of the budget if any.
func (h *Handlers) diskLine() string {
	line := "Indexes use " + humanfmt.BytesUint64(h.tracker.Used())
	if limit := h.tracker.Cap(); limit > 0 {
		line += " of " + humanfmt.BytesUint64(limit)
	}
	line += " on this server"
	if r := h.tracker.Reserved(); r > 0 {
		line += "; builds have reserved " + humanfmt.BytesUint64(r)
	}

	return line + "."
}

// ListingNotice says what the runs shown lack: the last listing failed,
// is still under way, or left some source buckets out.
type ListingNotice struct {
	FailedAt string
	// ListedAt is when the runs shown were listed; empty when none were.
	ListedAt string
	Reason   string
	Sources  []string
	Pending  bool
}

// listingNotice is nil when the last listing was complete.
func listingNotice(listing inventory.Listing, sources []string) *ListingNotice {
	n := &ListingNotice{Pending: listing.Pending(), Sources: sources}
	if !listing.At.IsZero() {
		n.ListedAt = templates.Timestamp(listing.At)
	}
	if listing.Err != nil {
		n.FailedAt = templates.Timestamp(listing.FailedAt)
		n.Reason = summarizeListingError(listing.Err.Error())
	}
	if !n.Pending && n.FailedAt == "" && len(sources) == 0 {
		return nil
	}

	return n
}
