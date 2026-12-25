package handlers

import (
	"cmp"
	"context"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/templates"
)

// runsShown is how many of an inventory's newest runs its page lists
// before "Show all"; loaded, building and failed ones always are.
const runsShown = 50

// RunsData is one inventory's runs, newest first.
type RunsData struct {
	Title  string
	Config string
	// Terms is what its runs list and what loads and keeps them.
	Terms string
	// ListError is why S3 couldn't list the runs.
	ListError string
	Notice    *ListingNotice
	// SelfURL shows the page as it is, ToggleURL with the older runs
	// shown or hidden again.
	SelfURL   string
	ToggleURL string
	Disk      string
	Rows      []RunRow
	// Unpriced are the classes the rows' costs leave out.
	Unpriced []string
	// Hidden counts the runs left out; All is set when none may be.
	Hidden int
	All    bool
}

// RunRow is one run, its change since the run before it, and its build
// log when open.
type RunRow struct {
	*RunView

	Change *RunChange
	Log    *BuildLog
	// First: no earlier run was ever loaded.
	First bool
	// OnDisk is a loaded run's index size.
	OnDisk    string
	LogToggle string
}

// RunsPage renders an inventory's runs, or just their block for its own
// refresh. ?log=<run> opens that run's build log, ?all=1 lists every run.
func (h *Handlers) RunsPage(w http.ResponseWriter, r *http.Request) {
	config := pathParam(r, "src") + "/" + pathParam(r, "name")
	views, listing := h.knownRuns(r.Context())
	views = slices.DeleteFunc(views, func(v inventory.MergedInventory) bool { return v.Name == "" || v.ConfigID() != config })
	configs, _ := h.groupRuns(r.Context(), views)
	if len(configs) == 0 {
		h.errorPage(w, r, http.StatusNotFound, "No such inventory", "S3 lists no inventory "+config+", and none of its runs was ever loaded here.")

		return
	}
	data := h.runsData(r.Context(), &configs[0], r.URL.Query())
	if h.discovery.Enabled() {
		data.Notice = listingNotice(listing, nil)
	}
	if wantsHTMXPartial(r) {
		h.renderHTMLPartial(w, r, "runs.html", "render runs", data)

		return
	}
	h.renderHTML(w, r, "runs.html", "render runs page", data)
}

func (h *Handlers) runsData(ctx context.Context, c *configRuns, q url.Values) RunsData {
	open, all := q.Get("log"), q.Get("all") != ""
	link := func(log string, all bool) string {
		v := url.Values{}
		if log != "" {
			v.Set("log", log)
		}
		if all {
			v.Set("all", "1")
		}
		if len(v) == 0 {
			return runsHref(h.base, c.id())
		}

		return runsHref(h.base, c.id()) + "?" + v.Encode()
	}
	data := RunsData{
		Title: c.SourceBucket + " / " + c.Name + ": runs", Config: c.id(), Terms: h.runsTerms(c), ListError: c.ListError,
		SelfURL: link(open, all), ToggleURL: link(open, !all), All: all, Disk: h.diskLine(),
	}
	var cost, size []*templates.Change
	var figures []*RunFigures
	for i := range c.Runs {
		run := &c.Runs[i]
		if !all && i >= runsShown && run.Run != open && !run.State.IsLoaded() && !run.Busy() && !run.Failed() {
			data.Hidden++

			continue
		}
		h.addFit(ctx, run)
		row := RunRow{RunView: run, LogToggle: link(run.Run, all)}
		if run.Figures != nil {
			figures = append(figures, run.Figures)
			if prev := c.since(i); prev != nil {
				row.Change = new(changeSince(prev.Figures, run.Figures))
				cost, size = append(cost, &row.Change.Cost), append(size, &row.Change.Size)
			} else {
				row.First = true
			}
		}
		if info, ok := h.manager.Get(run.CompositeID()); ok && run.State.IsLoaded() {
			row.OnDisk = templates.Bytes(info.IndexBytes).Short
		}
		if run.Run == open {
			row.Log, row.LogToggle = h.buildLog(ctx, run), link("", all)
		}
		data.Rows = append(data.Rows, row)
	}
	markBig(cost)
	markBig(size)
	data.Unpriced = unpricedIn(figures...)

	return data
}

// runsTerms is what the inventory's runs list and how they get here: "All
// versions, CSV. New runs load by themselves; the newest 2 stay loaded.".
func (h *Handlers) runsTerms(c *configRuns) string {
	var parts []string
	for i := range c.Runs {
		if t := c.Runs[i].Totals; t != nil && t.Source != nil {
			versions := "Current versions"
			if t.Source.AllVersions {
				versions = "All versions"
			}
			parts = append(parts, versions)

			break
		}
	}
	if i := slices.IndexFunc(c.Runs, func(r RunView) bool { return r.FileFormat != "" }); i >= 0 {
		parts = append(parts, c.Runs[i].FileFormat)
	}
	terms := strings.Join(parts, ", ")
	if terms != "" {
		terms += ". "
	}
	if !h.autoLoads(c.id()) {
		return terms + "New runs are loaded by hand."
	}
	keep := h.policies.For(c.id()).Keep
	if keep == 1 {
		return terms + "New runs load by themselves; the newest stays loaded."
	}

	return terms + "New runs load by themselves; the newest " + templates.Count(uint64(keep)).Short + " stay loaded."
}

// RunNote is what Browse says about the runs it doesn't show: one that
// failed, is being loaded, could be, or was since.
type RunNote struct {
	// Run is the run it is about, nil when there is nothing to say.
	Run    *RunView
	Config string
	// SelfURL is the note again.
	SelfURL string
	// ShowURL opens the newest loaded run, when it isn't the one shown.
	ShowURL string
	// Since is the date changes are since, when Run failed in between.
	Since string
	// Unloaded: the run shown isn't loaded any more.
	Unloaded bool
}

// runNoteFor builds the note beside shown, a run of config, compared with
// since. Latest says shown was not asked for by name, but as the newest.
func (h *Handlers) runNoteFor(ctx context.Context, config, shown, since string, latest bool) RunNote {
	q := url.Values{"shown": {shown}, "since": {since}}
	if latest {
		q.Set("latest", trueLiteral)
	}
	note := RunNote{Config: config, SelfURL: h.base.Path("/partials/browse/note/"+config) + "?" + q.Encode()}
	views, _ := h.knownRuns(ctx)
	views = slices.DeleteFunc(views, func(v inventory.MergedInventory) bool { return v.Run == "" || v.ConfigID() != config })
	configs, _ := h.groupRuns(ctx, views)
	if len(configs) == 0 {
		note.Unloaded = shown != ""

		return note
	}
	runs := configs[0].Runs
	i := slices.IndexFunc(runs, func(r RunView) bool { return r.Run == shown })
	note.Unloaded = i < 0 || !runs[i].State.IsLoaded()
	newest := configs[0].newestLoaded()
	if newest >= 0 && runs[newest].Run != shown && (latest || note.Unloaded) {
		note.Run, note.ShowURL = &runs[newest], h.base.BrowseLink(templates.BrowseView{Inventory: config}, "")

		return note
	}
	if latest {
		if j := slices.IndexFunc(runs, func(r RunView) bool { return r.Run > shown && r.notShown() }); j >= 0 {
			h.addFit(ctx, &runs[j])
			note.Run = &runs[j]

			return note
		}
	}
	note.addFailedSince(runs, shown, since)

	return note
}

// notShown: the run could be shown and isn't yet.
func (r *RunView) notShown() bool { return !r.Gone && (r.Busy() || r.Failed() || r.CanLoad()) }

// addFailedSince adds the newest run that failed between the one shown
// and the one it is compared with.
func (n *RunNote) addFailedSince(runs []RunView, shown, since string) {
	if since == "" {
		return
	}
	j := slices.IndexFunc(runs, func(r RunView) bool { return r.Run < shown && r.Run > since && r.Failed() })
	if j < 0 {
		return
	}
	n.Run = &runs[j]
	if k := slices.IndexFunc(runs, func(r RunView) bool { return r.Run == since }); k >= 0 {
		n.Since = runs[k].Date
	}
}

// BrowseNotePartial renders Browse's note about an inventory's other runs
// again after one of them changed.
func (h *Handlers) BrowseNotePartial(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	config := pathParam(r, "src") + "/" + pathParam(r, "name")
	note := h.runNoteFor(r.Context(), config, q.Get("shown"), q.Get("since"), q.Get("latest") == trueLiteral)
	h.renderHTMLPartial(w, r, "run_note.html", "render run note", note)
}

// loadedInventory is one inventory's loaded runs, or an index registered
// by hand, which has no runs: its one entry's Run is "".
type loadedInventory struct {
	// Param names it in URLs: "<source>/<name>", or the index's ID.
	Param string
	Label string
	Runs  []loadedRun
	cost  uint64
	bytes uint64
}

// loadedRun is one loaded run, by date.
type loadedRun struct {
	ID    inventory.ID
	Run   string
	Long  string
	Short string
}

// loadedInventories lists what Browse can open, by name, each inventory's
// runs newest first.
func (h *Handlers) loadedInventories() []loadedInventory {
	byParam := map[string]*loadedInventory{}
	newest := map[string]*inventory.Info{}
	infos := h.manager.List()
	for i := range infos {
		info := &infos[i]
		if info.State != inventory.StateLoaded {
			continue
		}
		param, label, run := string(info.ID), info.Name, ""
		if p := info.ID.Split(); p.OK {
			param, label, run = p.Source+"/"+p.Inventory, p.Source+" / "+p.Inventory, p.Run
		}
		inv, ok := byParam[param]
		if !ok {
			inv = &loadedInventory{Param: param, Label: label}
			byParam[param] = inv
		}
		inv.Runs = append(inv.Runs, loadedRun{ID: info.ID, Run: run})
		if cur, ok := newest[param]; !ok || cur.ID < info.ID {
			newest[param] = info
		}
	}
	out := make([]loadedInventory, 0, len(byParam))
	for param, inv := range byParam {
		slices.SortFunc(inv.Runs, func(a, b loadedRun) int { return strings.Compare(b.Run, a.Run) })
		names := make([]string, len(inv.Runs))
		for i := range inv.Runs {
			names[i] = inv.Runs[i].Run
		}
		dates := newRunDates(time.Now(), names)
		for i := range inv.Runs {
			inv.Runs[i].Long, inv.Runs[i].Short = dates.long(names[i]), dates.short(names[i])
		}
		if f := h.figures(newest[param].Totals); f != nil {
			inv.cost, inv.bytes = f.CostMicro, f.Bytes
		}
		out = append(out, *inv)
	}
	slices.SortFunc(out, func(a, b loadedInventory) int {
		return cmp.Or(strings.Compare(a.Label, b.Label), strings.Compare(a.Param, b.Param))
	})

	return out
}

// costliest is the inventory Browse opens when none is named: the
// overview's first; nil when none is loaded.
func costliest(invs []loadedInventory) *loadedInventory {
	var top *loadedInventory
	for i := range invs {
		if inv := &invs[i]; top == nil || inv.cost > top.cost || inv.cost == top.cost && inv.bytes > top.bytes {
			top = inv
		}
	}

	return top
}
