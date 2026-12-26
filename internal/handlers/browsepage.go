package handlers

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/rs/zerolog"
)

// sinceNone is the since parameter that compares with no run.
const sinceNone = "none"

// childrenTarget is the element a sort or page link of the children
// swaps, leaving the level's other panels as they are.
const childrenTarget = "children"

// BrowsePageData is the Browse page.
type BrowsePageData struct {
	Level *BrowseLevelView
	Note  *RunNote
	Title string
	Form  LevelForm
	// The pickers.
	Inventories, Runs, Since []PickOption
	RunsHref                 string
	// Unavailable is what was asked for and isn't loaded.
	Unavailable string
	Error       string
	// ShownHeaders names the runs on the page to its partials, as JSON.
	ShownHeaders string
}

// The headers by which a partial's request names the runs its page shows,
// which its URL leaves out when they are the default: a newer run may
// have loaded since.
const (
	headerShownRun   = "X-Browse-Run"
	headerShownSince = "X-Browse-Since"
)

// PickOption is one choice of a picker.
type PickOption struct {
	Value, Label string
	Selected     bool
}

// BrowseLevelView is one prefix of a run: its totals, where its space is,
// what changed since another run and its children.
type BrowseLevelView struct {
	RunFigures

	Nav     LevelNav
	Missing *MissingPrefix
	// Since is the run changes are since, by date; empty for none.
	Since       string
	Change      *RunChange
	AvgObject   templates.Quantity
	Coverage    string
	ClassLine   string
	Classes     []ClassRow
	Space       *SpaceView
	Changes     *ChangesView
	Children    ChildrenView
	CompareHref string
}

// MissingPrefix is a prefix the run lacks and what may have been meant.
type MissingPrefix struct {
	Name template.HTML
	// Matches are the prefixes under Parent whose names start with Start.
	Matches       []ChildLink
	Parent, Start template.HTML
	Total         uint64
	// SinceHref opens the prefix in the run compared with, when that has it.
	SinceHref string
}

// More reports whether Matches leaves some out.
func (m MissingPrefix) More() bool { return m.Total > uint64(len(m.Matches)) }

// ChildLink names a prefix and opens it.
type ChildLink struct {
	Name template.HTML
	Href string
}

// ClassRow is one storage class of a prefix, or its old versions.
type ClassRow struct {
	RunFigures

	Name   string
	ShareH string
	Change *RunChange
	// Old: the old versions, which the classes hold too.
	Old bool
}

// SpaceView is "Where the space is": a few prefixes at any depth, each
// with what the others don't hold. Without Rows, Even says how it is
// spread.
type SpaceView struct {
	Even string
	Foot string
	Rows []SpaceRow
}

// SpaceRow is one prefix, or with no Href what none of them holds.
type SpaceRow struct {
	ChildLink

	Note       string
	Size       templates.Quantity
	ShareH     string
	ShareWidth string
}

// ChangesView is "What changed": the prefixes at any depth that changed
// most. Without Rows, None says why.
type ChangesView struct {
	None    string
	Foot    string
	Rows    []ChangeRow
	HasCost bool
}

// ChangeRow is one prefix's own change, or with no Href the rest's.
type ChangeRow struct {
	ChildLink

	Tag        string
	Size, Cost templates.Change
}

// ChildrenView is the table of a level's children.
type ChildrenView struct {
	Nav  LevelNav
	Rows []ChildRow
	// Count is "all 5" or "1–100 of 2,400".
	Count string
	// DirectURL loads the row of the objects directly at a level too large
	// to read for it before the page.
	DirectURL string
	Since     bool
	HasCost   bool
}

// ChildRow is one child prefix or, when Direct, the objects directly at
// the level. Its cells are plain fields: a template looks up a promoted
// field or a method slowly, and a page has up to 500 rows.
type ChildRow struct {
	Figures             RunFigures
	Name                template.HTML
	Href                string
	Size, Cost, Objects template.HTML
	Change              *RunChange
	ShareH              string
	// Tag is "new" or "gone" for a child only one run has.
	Tag    string
	Direct bool
	// Gone: only the run compared with has it.
	Gone bool
}

func newChildRow(f RunFigures) ChildRow {
	return ChildRow{Figures: f, Size: f.SizeH().HTML(), Cost: f.CostH().HTML(), Objects: f.ObjectsH().HTML()}
}

// browseTarget is what a Browse request asks for: the loaded inventory,
// its run and the run it is compared with.
type browseTarget struct {
	browseViewOptions

	inv *loadedInventory
	run *loadedRun
	// since is nil when there is nothing to compare with.
	since *loadedRun
	// link keeps what the URL named; what it left out follows the newest
	// runs.
	link templates.BrowseView
	// missing says what was named and isn't loaded.
	missing string
}

// resolveShown is resolveBrowse for a partial of a page: the runs are the
// ones the page shows, or missing when one is no longer loaded.
func resolveShown(r *http.Request, invs []loadedInventory) browseTarget {
	q := r.URL.Query()
	asked := resolveBrowse(q, invs)
	run, since := r.Header.Get(headerShownRun), r.Header.Get(headerShownSince)
	if run == "" {
		return asked
	}
	q.Set(paramRun, run)
	q.Set(paramSince, since)
	shown := resolveBrowse(q, invs)
	shown.link = asked.link
	if shown.run != nil && since != sinceNone && (shown.since == nil || shown.since.Run != since) {
		shown.run, shown.missing = nil, "The run compared with isn't loaded any more. Reload the page."
	}

	return shown
}

// resolveBrowse finds what q asks for among invs. Without an inventory it
// is the costliest, without a run the newest loaded, and without since the
// loaded run before that.
func resolveBrowse(q url.Values, invs []loadedInventory) browseTarget {
	t := browseTarget{browseViewOptions: parseBrowseOptions(q)}
	sorted := inventory.NormalizePageSort(q.Get("sort"), q.Get("dir"))
	t.sortBy, t.dir, t.typed = sorted.Col, sorted.Dir, true
	t.link = templates.BrowseView{Inventory: q.Get(paramInventory), Run: q.Get(paramRun), Since: q.Get(paramSince), PageSize: pageSizeParam(t.pageSize)}
	if t.link.Inventory == "" {
		if t.inv = costliest(invs); t.inv == nil {
			return t
		}
		t.link.Inventory = t.inv.Param
	} else if i := slices.IndexFunc(invs, func(v loadedInventory) bool { return v.Param == t.link.Inventory }); i >= 0 {
		t.inv = &invs[i]
	} else {
		t.missing = "No run of " + t.link.Inventory + " is loaded."

		return t
	}
	at := 0
	if t.link.Run != "" {
		if at = t.inv.index(t.link.Run); at < 0 {
			t.missing = "The run " + humanfmt.RunTimestamp(t.link.Run) + " isn't loaded."

			return t
		}
	}
	t.run = &t.inv.Runs[at]
	t.inventoryID = t.run.ID
	if t.link.Since == sinceNone || at == len(t.inv.Runs)-1 {
		return t
	}
	since := at + 1
	if t.link.Since != "" {
		if i := t.inv.index(t.link.Since); i > at {
			since = i
		} else {
			t.link.Since = "" // unloaded since, or not an earlier run
		}
	}
	t.since = &t.inv.Runs[since]
	t.compareWith = t.since.ID

	return t
}

func (v *loadedInventory) index(run string) int {
	return slices.IndexFunc(v.Runs, func(r loadedRun) bool { return r.Run == run })
}

// levelTarget is the element a level swaps into.
const levelTarget = "#browse-target"

// levelQuery is the query of the view, for its links under base.
func (t *browseTarget) levelQuery(base templates.BasePath) levelQuery {
	keep := url.Values{}
	for name, v := range map[string]string{paramInventory: t.link.Inventory, paramRun: t.link.Run, paramSince: t.link.Since} {
		if v != "" {
			keep.Set(name, v)
		}
	}

	return levelQuery{
		keep: keep, path: base.Path("/browse"), target: levelTarget, form: "browse-form",
		prefix: t.prefix, sortBy: t.sortBy, dir: t.dir, defaultSort: inventory.SortColSize, pageSize: t.pageSize,
	}
}

// BrowsePage serves the full page, the level and the level's children at
// one URL, by what htmx asks for.
func (h *Handlers) BrowsePage(w http.ResponseWriter, r *http.Request) {
	invs := h.loadedInventories()
	if wantsHTMXPartial(r) {
		t := resolveShown(r, invs)
		h.browsePartial(w, r, &t)

		return
	}
	t := resolveBrowse(r.URL.Query(), invs)
	data := BrowsePageData{Title: "Browse", Unavailable: t.missing, Form: t.levelQuery(h.base).levelForm()}
	data.pick(invs, &t)
	status := http.StatusOK
	if t.run != nil {
		view, err := h.browseLevel(r.Context(), &t)
		switch {
		case err == nil:
			data.Level, data.Form = view, view.Nav.Form
		case errors.Is(err, inventory.ErrNotFound), errors.Is(err, inventory.ErrNotLoaded):
			data.Unavailable = "This run was just unloaded."
		default:
			zerolog.Ctx(r.Context()).Error().Err(err).Stringer("id", t.inventoryID).Msg("browse level")
			data.Error, status = levelReadFailed, http.StatusInternalServerError
		}
	}
	if t.run != nil && t.run.Run != "" {
		since, shownSince := "", sinceNone
		if t.since != nil {
			since, shownSince = t.since.Run, t.since.Run
		}
		data.ShownHeaders = fmt.Sprintf("{%q:%q,%q:%q}", headerShownRun, t.run.Run, headerShownSince, shownSince)
		data.Note = new(h.runNoteFor(r.Context(), t.inv.Param, t.run.Run, since, t.link.Run == ""))
	}
	if strings.Contains(t.link.Inventory, "/") {
		data.RunsHref = runsHref(h.base, t.link.Inventory)
	}
	h.renderHTMLStatus(w, r, status, "browse.html", "failed to render browse page", data)
}

func (h *Handlers) browsePartial(w http.ResponseWriter, r *http.Request, t *browseTarget) {
	if t.run == nil {
		http.Error(w, cmp.Or(t.missing, "No run is loaded."), http.StatusConflict)

		return
	}
	if r.Header.Get("HX-Target") == childrenTarget {
		view, err := h.browseChildren(r.Context(), t)
		if err != nil {
			h.browseError(w, r, t.inventoryID, err)

			return
		}
		h.renderHTMLPartial(w, r, "browse_children.html", "failed to render children", view)

		return
	}
	view, err := h.browseLevel(r.Context(), t)
	if err != nil {
		h.browseError(w, r, t.inventoryID, err)

		return
	}
	h.renderHTMLPartial(w, r, "browse_level.html", "failed to render browse level", view)
}

// browseError answers a partial of a level that can't be read.
func (h *Handlers) browseError(w http.ResponseWriter, r *http.Request, id inventory.ID, err error) {
	if errors.Is(err, inventory.ErrNotFound) || errors.Is(err, inventory.ErrNotLoaded) {
		http.Error(w, "This run is no longer loaded. Load it on the Overview.", http.StatusConflict)

		return
	}
	zerolog.Ctx(r.Context()).Error().Err(err).Stringer("id", id).Msg("browse level")
	http.Error(w, levelReadFailed, http.StatusInternalServerError)
}

// pick fills the three pickers. The newest run and the default run to
// compare with have no value, so that they stay the defaults.
func (d *BrowsePageData) pick(invs []loadedInventory, t *browseTarget) {
	for i := range invs {
		d.Inventories = append(d.Inventories, PickOption{Value: invs[i].Param, Label: invs[i].Label, Selected: t.inv != nil && invs[i].Param == t.inv.Param})
	}
	if t.inv == nil && len(invs) > 0 {
		d.Inventories = append([]PickOption{{Label: "pick a loaded inventory", Selected: true}}, d.Inventories...)
	}
	if t.inv == nil || t.inv.Runs[0].Run == "" {
		return
	}
	shown := -1
	for i := range t.inv.Runs {
		run := &t.inv.Runs[i]
		o := PickOption{Value: run.Run, Label: run.Long, Selected: run == t.run}
		if i == 0 {
			o.Value, o.Label = "", run.Long+" (latest)"
		}
		if o.Selected {
			shown = i
		}
		d.Runs = append(d.Runs, o)
	}
	if t.run == nil {
		d.Runs = append([]PickOption{{Label: "pick a loaded run", Selected: true}}, d.Runs...)
		d.Runs[1].Value = t.inv.Runs[0].Run

		return
	}
	for i := shown + 1; i < len(t.inv.Runs); i++ {
		run := &t.inv.Runs[i]
		o := PickOption{Value: run.Run, Label: run.Long, Selected: run == t.since}
		if i == shown+1 {
			o.Value = ""
		}
		d.Since = append(d.Since, o)
	}
	if len(d.Since) > 0 {
		d.Since = append(d.Since, PickOption{Value: sinceNone, Label: "nothing", Selected: t.since == nil})
	}
}

// withRuns calls fn with the run's index and that of the run it is
// compared with, nil without one.
func (h *Handlers) withRuns(ctx context.Context, t *browseTarget, fn func(idx, before *indexread.Index) error) error {
	var err error
	if t.since == nil {
		err = h.manager.WithIndex(t.inventoryID, func(idx *indexread.Index) error { return fn(idx, nil) })
	} else {
		err = h.manager.WithTwoIndexes(ctx, t.inventoryID, t.compareWith, fn)
	}
	if err != nil {
		return fmt.Errorf("browse: %w", err)
	}

	return nil
}

// browseLevel reads and formats the level t asks for.
func (h *Handlers) browseLevel(ctx context.Context, t *browseTarget) (*BrowseLevelView, error) {
	view := &BrowseLevelView{}
	if t.since != nil {
		view.Since = t.since.Short
	}
	err := h.withRuns(ctx, t, func(idx, before *indexread.Index) error {
		t.resolvePrefix(idx)
		pos, ok := idx.Lookup(t.prefix)
		if !ok {
			var err error
			view.Missing, err = h.missingPrefix(idx, before, t)
			view.Nav = buildLevelNav(t.levelQuery(h.base), t.rootLabel(), nil, BrowsePagination{})

			return err
		}

		return h.fillLevel(view, idx, before, pos, t)
	})
	if err != nil {
		return nil, err
	}

	return view, nil
}

// resolvePrefix makes a typed prefix the one it means in idx.
func (t *browseTarget) resolvePrefix(idx *indexread.Index) {
	t.prefix = inventory.ResolvePrefix(t.prefix, t.inventoryID.Split().Source, func(p string) bool {
		_, ok := idx.Lookup(p)

		return ok
	})
}

func (t *browseTarget) rootLabel() string { return rootLabel(t.inventoryID) }

func (h *Handlers) fillLevel(view *BrowseLevelView, idx, before *indexread.Index, pos uint64, t *browseTarget) error {
	classes := idx.TierBreakdown(pos)
	view.RunFigures = h.figuresOf(idx, idx.Stats(pos), classes)
	if view.Objects > 0 {
		view.AvgObject = templates.Bytes(view.Bytes / view.Objects)
	}
	var classesBefore []format.TierBreakdown
	if before != nil {
		was := RunFigures{CostKnown: true, NoClasses: before.NoStorageClass()}
		if p, ok := before.Lookup(t.prefix); ok {
			classesBefore = before.TierBreakdown(p)
			was = h.figuresOf(before, before.Stats(p), classesBefore)
		}
		view.Change = new(changeSince(&was, &view.RunFigures))
		view.Unpriced = unpricedIn(&view.RunFigures, &was)
		view.CompareHref = h.base.CompareLink(string(t.compareWith), string(t.inventoryID), t.prefix, "", false)
	}
	view.Coverage = h.coverageText(idx, pos, classes)
	if !idx.NoStorageClass() {
		view.Classes = h.classRows(classes, classesBefore, before != nil && !before.NoStorageClass(), &view.RunFigures)
		view.ClassLine = classLine(view.Classes, &view.RunFigures)
	}

	space, err := h.space(idx, t.prefix, defaultSplitParts)
	if err != nil {
		return err
	}
	view.Space = h.spaceView(&space, t)
	if before != nil {
		changes, err := h.changes(before, idx, t.prefix, defaultSplitParts)
		if err != nil {
			return err
		}
		view.Changes = h.changesView(&changes, t)
	}
	view.Children, err = h.children(idx, before, pos, t)
	view.Nav = view.Children.Nav
	view.Nav.Target = levelTarget

	return err
}

// figuresOf prices what a prefix holds.
func (h *Handlers) figuresOf(idx *indexread.Index, s indexread.Stats, classes []format.TierBreakdown) RunFigures {
	return RunFigures{
		Objects: s.ObjectCount, Bytes: s.TotalBytes, NoClasses: idx.NoStorageClass(),
		CostMicro: h.prices.MonthlyTotal(classes), CostKnown: s.ObjectCount == 0 || h.prices.Priced(classes),
		Unpriced: h.prices.Unpriced(classes),
	}
}

// coverageText says when the run was scanned, what its numbers count and
// what they leave out.
func (h *Handlers) coverageText(idx *indexread.Index, pos uint64, classes []format.TierBreakdown) string {
	var out []string
	src, known := idx.Source()
	if known && !src.ScannedAt.IsZero() {
		out = append(out, "Scanned "+src.ScannedAt.UTC().Format(dayYearLayout+timeLayout)+" UTC.")
	}
	switch old, told := idx.Noncurrent(pos); {
	case !known:
	case !src.AllVersions:
		out = append(out, "Counts current versions only: old versions, if the bucket keeps any, aren't in this inventory.")
	case !told:
		out = append(out, "Counts every stored version. How much of it is old versions is unknown: the inventory has no IsLatest column.")
	case old.ObjectCount == 0:
		out = append(out, "Counts every stored version; none here is an old one.")
	default:
		share, _ := shareOf(old.TotalBytes, idx.Stats(pos).TotalBytes)
		text := "Counts every stored version: old ones are " + share + " of the size, " + humanfmt.BytesUint64(old.TotalBytes)
		if cost := h.noncurrent(&old, classes); !idx.NoStorageClass() {
			text += " and " + pricing.FormatCost(cost.MonthlyCostMicrodollars) + "/mo"
		}
		out = append(out, text+".")
	}
	out = append(out, "Not included: incomplete uploads, requests, transfer.")
	if idx.NoStorageClass() {
		return strings.Join(append(out, "No storage classes or cost: the inventory has no StorageClass column."), " ")
	}
	if name := h.priceTable.Name; name != "" {
		out = append(out, "Prices: "+name+".")
	}
	if known && !src.AccessTier && slices.ContainsFunc(classes, func(c format.TierBreakdown) bool { return strings.HasPrefix(c.TierID.Name(), "INTELLIGENT_TIERING") }) {
		out = append(out, "Intelligent-Tiering is all priced as Frequent: the inventory has no access tier column.")
	}

	return strings.Join(out, " ")
}

// classRows is the prefix by storage class, largest first, then its old
// versions; with compared, beside what it held before.
func (h *Handlers) classRows(classes, before []format.TierBreakdown, compared bool, whole *RunFigures) []ClassRow {
	byID := map[tiers.ID][2]format.TierBreakdown{}
	for _, c := range classes {
		byID[c.TierID] = [2]format.TierBreakdown{{}, c}
	}
	for _, c := range before {
		byID[c.TierID] = [2]format.TierBreakdown{c, byID[c.TierID][1]}
	}
	figures := func(classes ...format.TierBreakdown) RunFigures {
		f := RunFigures{CostMicro: h.prices.MonthlyTotal(classes)}
		for _, c := range classes {
			f.Objects += c.ObjectCount
			f.Bytes += c.Bytes
		}
		f.CostKnown = f.Objects == 0 || h.prices.Priced(classes)

		return f
	}
	row := func(name string, was, is RunFigures) ClassRow {
		r := ClassRow{RunFigures: is, Name: name}
		r.ShareH, _ = shareOf(is.Bytes, whole.Bytes)
		if compared {
			r.Change = new(changeSince(&was, &is))
		}

		return r
	}
	rows := make([]ClassRow, 0, len(byID)+1)
	for id, c := range byID {
		rows = append(rows, row(templates.TierLabel(id.Name()), figures(c[0]), figures(c[1])))
	}
	slices.SortFunc(rows, func(a, b ClassRow) int { return cmp.Or(cmp.Compare(b.Bytes, a.Bytes), strings.Compare(a.Name, b.Name)) })
	was, is := format.AppendNoncurrent(nil, before), format.AppendNoncurrent(nil, classes)
	if len(was)+len(is) > 0 {
		old := row("Old versions, counted above", figures(was...), figures(is...))
		old.Old = true
		rows = append(rows, old)
	}

	return rows
}

// classLineMax is how many storage classes the closed table's line names.
const classLineMax = 3

// classLine sums the class table up: "Standard 76% of size, 85% of cost;
// Standard-IA 24% of size, 15% of cost".
func classLine(rows []ClassRow, whole *RunFigures) string {
	var parts []string
	left := 0
	for i := range rows {
		r := &rows[i]
		switch {
		case r.Objects == 0 || r.Old:
			continue
		case len(parts) == classLineMax:
			left++

			continue
		}
		part := r.Name + " " + wholeShare(r.Bytes, whole.Bytes) + " of size"
		if whole.CostMicro > 0 && r.CostKnown {
			part += ", " + wholeShare(r.CostMicro, whole.CostMicro) + " of cost"
		}
		parts = append(parts, part)
	}
	if left > 0 {
		parts = append(parts, fmt.Sprintf("%d more", left))
	}

	return strings.Join(parts, "; ")
}

// wholeShare is part of whole in whole percent: "44%", "<1%".
func wholeShare(part, whole uint64) string {
	if whole == 0 || part == 0 {
		return "0%"
	}
	const all = 100
	share := float64(part) / float64(whole) * all
	switch {
	case part >= whole:
		return "100%"
	case share < 1:
		return "<1%"
	case all-share < 1:
		return ">99%"
	default:
		return fmt.Sprintf("%.0f%%", share)
	}
}

// childName shows a name below a level; one that starts with an empty
// part says so.
func childName(name string) template.HTML {
	if strings.HasPrefix(name, "/") {
		return templates.KeyHTML("") + templates.KeyHTML(name)
	}

	return templates.KeyHTML(name)
}

// under is the prefix name below the level's, linked.
func (h *Handlers) under(t *browseTarget, name string) ChildLink {
	return ChildLink{Name: childName(strings.TrimPrefix(name, t.prefix)), Href: h.base.BrowseLink(t.link, name)}
}

// spaceView is nil when the children alone say where the space is.
func (h *Handlers) spaceView(s *client.SpaceResponse, t *browseTarget) *SpaceView {
	total := s.Total.TotalBytes
	if len(s.Parts) == 0 {
		if s.Children == 0 || total == 0 {
			return nil
		}
		share := "under 0.1%"
		if s.LargestChildBytes > 0 {
			share, _ = shareOf(s.LargestChildBytes, total)
		}

		return &SpaceView{Even: "No prefix stands out: the largest of " + templates.Plural(int(s.Children), "child", "children") + " holds " + share + "."}
	}
	if s.AllDirect {
		return nil
	}
	view := &SpaceView{Foot: "No other prefix reaches " + humanfmt.BytesUint64(s.MinBytes) + "."}
	add := func(link ChildLink, bytes uint64, note string) {
		row := SpaceRow{ChildLink: link, Size: templates.Bytes(bytes), Note: note}
		row.ShareH, row.ShareWidth = shareOf(bytes, total)
		view.Rows = append(view.Rows, row)
	}
	for i := range s.Parts {
		p := &s.Parts[i]
		note := ""
		switch {
		case p.Own.TotalBytes < p.TotalBytes:
			note = "without those listed below it"
		case p.Children > 0:
			note = templates.Plural(int(p.Children), "child", "children") + ", none large"
		}
		add(h.under(t, p.Prefix), p.Own.TotalBytes, note)
	}
	if s.Rest.TotalBytes > 0 {
		add(ChildLink{}, s.Rest.TotalBytes, "")
	}

	return view
}

func (h *Handlers) changesView(c *client.ChangesResponse, t *browseTarget) *ChangesView {
	view := &ChangesView{HasCost: c.HasCost}
	row := func(link ChildLink, a client.ChangesAmounts) ChangeRow {
		r := ChangeRow{ChildLink: link, Size: templates.ChangeOf(a.From.TotalBytes, a.To.TotalBytes, templates.Bytes)}
		if c.HasCost {
			r.Cost = templates.ChangeOf(a.From.MonthlyCostMicrodollars, a.To.MonthlyCostMicrodollars, templates.Cost)
		}

		return r
	}
	from, to := &c.From.Stats, &c.To.Stats
	if len(c.Parts) == 0 {
		if from.TotalBytes == to.TotalBytes && from.ObjectCount == to.ObjectCount && slices.Equal(from.TierBreakdown, to.TierBreakdown) {
			view.None = "The totals didn't change."
		} else {
			view.None = "No prefix stands out: none changed by " + humanfmt.BytesUint64(c.MinBytes) + " or more."
		}

		return view
	}
	for i := range c.Parts {
		p := &c.Parts[i]
		r := row(h.under(t, p.Prefix), p.Own)
		switch p.Status {
		case client.CompareAdded:
			r.Tag = tagNew
		case client.CompareRemoved:
			r.Tag = tagGone
			r.Href = ""
		default:
		}
		view.Rows = append(view.Rows, r)
	}
	if rest := row(ChildLink{}, c.Rest); rest.Size.By > 0 || rest.Cost.By > 0 {
		view.Rows = append(view.Rows, rest)
	}
	column := make([]*templates.Change, len(view.Rows))
	for i := range view.Rows {
		column[i] = &view.Rows[i].Size
	}
	markBig(column)
	view.Foot = "No other prefix changed by " + humanfmt.BytesUint64(c.MinBytes) + "."

	return view
}

// missingPrefix finds what a prefix the run lacks may have meant.
func (h *Handlers) missingPrefix(idx, before *indexread.Index, t *browseTarget) (*MissingPrefix, error) {
	m := &MissingPrefix{Name: templates.KeyHTML(t.prefix)}
	if before != nil {
		if _, ok := before.Lookup(t.prefix); ok {
			v := t.link
			v.Run, v.Since = t.since.Run, ""
			m.SinceHref = h.base.BrowseLink(v, t.prefix)
		}
	}
	found, err := idx.MatchPrefix(t.prefix, maxMatches)
	if err != nil {
		return nil, fmt.Errorf("match prefix: %w", err)
	}
	m.Total, m.Start = found.Total, templates.KeyHTML(found.Start)
	if found.Parent != "" {
		m.Parent = templates.KeyHTML(found.Parent)
	}
	for _, name := range found.Prefixes {
		m.Matches = append(m.Matches, ChildLink{Name: childName(name), Href: h.base.BrowseLink(t.link, name)})
	}

	return m, nil
}
