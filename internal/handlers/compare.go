package handlers

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"html/template"
	"math"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/rs/zerolog"
)

// ComparePicker is the per-configuration run list driving the from/to
// dropdowns. Each configuration's loaded runs are grouped under their
// "<src>/<inv>" label, mirroring the Browse picker's <optgroup>
// presentation so the two pages feel coherent.
type ComparePicker struct {
	Groups []ComparePickerGroup
}

// PickerSide is the picker with one side's choice.
type PickerSide struct {
	ComparePicker

	Chosen inventory.ID
}

// With is the picker with chosen selected.
func (p ComparePicker) With(chosen inventory.ID) PickerSide {
	return PickerSide{ComparePicker: p, Chosen: chosen}
}

// ComparePickerGroup is one configuration with all of its loaded runs.
type ComparePickerGroup struct {
	ConfigLabel string
	Options     []ComparePickerOption
}

// ComparePickerOption is one loaded run inside a ComparePickerGroup.
type ComparePickerOption struct {
	ID    inventory.ID
	Label string // "<src>/<inv> · <run>" — self-identifying in the closed <select>
}

// ComparePageData is the typed page data for compare.html.
//
// Picker fills both dropdowns with every loaded run; the page's script
// narrows "to" to the runs "from" can be compared with.
type ComparePageData struct {
	Level       *CompareLevelView
	Title       string
	From        inventory.ID
	To          inventory.ID
	ConfigLabel string
	FromRun     string
	ToRun       string
	Error       string
	Form        LevelForm
	// Note says which run was picked for the side the request left
	// out, when that wasn't the obvious neighbour.
	Note string
	// RunsHref lists the runs of the one named.
	RunsHref string
	// Suggestions are the one-click comparisons the empty page offers.
	Suggestions []CompareSuggestion
	Picker      ComparePicker
	// SingleRun is set when the run named has no other loaded run of its
	// configuration to compare with.
	SingleRun bool
	// Unavailable is set when the one run named isn't loaded.
	Unavailable bool
}

// CompareSuggestion is a comparison of a configuration's two latest
// loaded runs.
type CompareSuggestion struct {
	ConfigLabel string
	FromRun     string
	ToRun       string
	Href        string
}

// compareSides is the pair of runs a compare page shows; see
// resolveCompareSides.
type compareSides struct {
	from, to    inventory.ID
	note        string
	singleRun   bool
	unavailable bool
}

// resolveCompareSides fills in the side a request left out with the
// adjacent loaded run of the same configuration: a baseline (from)
// alone is compared with the next newer run, a run to compare (to)
// alone with the next older one. When there is no run on that side,
// the run named moves to the other side and the note says so. A run
// named alone that isn't loaded is dropped and flagged unavailable. Of a
// pair that can't be compared, one run twice or runs of two
// configurations, the baseline stands. Any other pair, or none, is
// returned as it came.
func resolveCompareSides(picker ComparePicker, from, to inventory.ID) compareSides {
	note := ""
	if from != "" && to != "" && (from == to || !sameConfig(from, to)) {
		note = "The run to compare must be another run of the baseline's configuration, so the one next to the baseline was picked."
		if from == to {
			note = "A run can't be compared with itself, so the one next to it was picked."
		}
		to = ""
	}
	s := compareSides{from: from, to: to, note: note}
	if (from == "") == (to == "") {
		return s
	}
	given := from
	if given == "" {
		given = to
	}
	var opts []ComparePickerOption // the run's configuration, newest first
	i := -1
	for _, g := range picker.Groups {
		if i = slices.IndexFunc(g.Options, func(o ComparePickerOption) bool { return o.ID == given }); i >= 0 {
			opts = g.Options

			break
		}
	}
	switch {
	case i < 0:
		return compareSides{unavailable: true}
	case len(opts) < 2:
		s.singleRun, s.note = true, ""

		return s
	}
	run := describeRun(given).RunLabel
	switch {
	case from != "" && i > 0:
		s.to = opts[i-1].ID
	case from != "":
		s.from, s.to = opts[1].ID, given
		s.note = strings.TrimSpace(note + " " + run + " is the newest loaded run, so it is compared with the run before it.")
	case i < len(opts)-1:
		s.from = opts[i+1].ID
	default:
		s.from, s.to = given, opts[i-1].ID
		s.note = run + " is the oldest loaded run, so it is the baseline for the run after it."
	}

	return s
}

// compareSuggestions offers, for each configuration with at least two
// loaded runs, the comparison of its latest two, linked under base.
func compareSuggestions(picker ComparePicker, base templates.BasePath) []CompareSuggestion {
	var out []CompareSuggestion
	for _, g := range picker.Groups {
		if len(g.Options) < 2 {
			continue
		}
		from, to := g.Options[1].ID, g.Options[0].ID
		out = append(out, CompareSuggestion{
			ConfigLabel: g.ConfigLabel,
			FromRun:     describeRun(from).RunLabel,
			ToRun:       describeRun(to).RunLabel,
			Href:        base.CompareLink(string(from), string(to), "", "", false),
		})
	}

	return out
}

// CompareLevelView is the rendered comparison at one prefix.
type CompareLevelView struct {
	Nav LevelNav
	// ShowUnchangedURL is the link toggling the show_unchanged filter.
	ShowUnchangedURL string
	SwapURL          string
	// BrowseURL opens the prefix in the later run.
	BrowseURL     string
	Prefix        string
	PrefixName    template.HTML
	Self          CompareSelfView
	Children      []CompareChildView
	Pagination    BrowsePagination
	Status        CompareStatusCounts
	TotalChildren int
	HideUnchanged bool
	// HasCost is set when both runs' storage classes are known; NoCost
	// says which isn't otherwise.
	HasCost bool
	NoCost  string
	// Unpriced are the classes in either run the costs leave out.
	Unpriced []string
	NotFound bool
}

// CompareStatusCounts summarises the change set at this prefix.
type CompareStatusCounts struct {
	Added, Removed, Changed, Unchanged int
}

// CompareMetric is one number of a prefix in both runs and how it
// changed. A side without the prefix, or without a price, shows as "—".
type CompareMetric struct {
	Before templates.Quantity
	After  templates.Quantity
	Delta  templates.Change
	// Change is the change relative to Before: "+20%", "×12", "new" or
	// "gone"; empty when there is none to give.
	Change string
}

// HTML is the metric's cell.
func (m *CompareMetric) HTML() template.HTML {
	out := m.Delta.HTML()
	if m.Change != "" {
		out += template.HTML(` <span class="s m">(` + template.HTMLEscapeString(m.Change) + `)</span>`) //nolint:gosec // escaped
	}

	return out + "\n<div class=\"s m\">" + m.Before.HTML() + ` <span aria-hidden="true">→</span><span class="sr-only">to</span> ` + m.After.HTML() + `</div>`
}

// CompareSelfView is the prefix-level summary card.
type CompareSelfView struct {
	Size, Objects, Cost CompareMetric
}

// CompareChildView is one row in the children table: a child prefix or,
// when Direct, the objects directly at the level.
type CompareChildView struct {
	Name                template.HTML
	Status              string
	Href                string // drill-down link's URL, for rows with children
	Size, Objects, Cost CompareMetric
	// The cells, plain fields as a ChildRow's are.
	SizeH, ObjectsH, CostH template.HTML
	Direct                 bool
}

// ComparePage renders the comparison page. Same URL serves the full page
// or the inner level partial dispatched via wantsHTMXPartial, matching
// the Browse handler's pattern.
func (h *Handlers) ComparePage(w http.ResponseWriter, r *http.Request) {
	opts := parseCompareOpts(r.URL.Query())
	opts.typed = true
	if wantsHTMXPartial(r) {
		h.renderCompareLevelPartial(w, r, opts)

		return
	}
	h.renderCompareFullPage(w, r, opts)
}

// compareViewOptions bundles the query-string knobs ComparePage parses so
// the inner render functions and computeCompareLevel don't drown in
// positional parameters.
type compareViewOptions struct {
	from          inventory.ID
	to            inventory.ID
	prefix        string
	sortBy        string
	dir           string
	page          int
	pageSize      int
	hideUnchanged bool
	typed         bool // as browseViewOptions.typed
}

func (h *Handlers) renderCompareFullPage(w http.ResponseWriter, r *http.Request, opts compareViewOptions) {
	picker := buildComparePicker(h.manager.List())
	sides := resolveCompareSides(picker, opts.from, opts.to)
	opts.from, opts.to = sides.from, sides.to
	data := ComparePageData{
		Title:       "Compare runs",
		Picker:      picker,
		From:        opts.from,
		To:          opts.to,
		Form:        opts.levelQuery(h.base).levelForm(),
		Note:        sides.note,
		SingleRun:   sides.singleRun,
		Unavailable: sides.unavailable,
	}

	if sides.singleRun {
		data.RunsHref = runsHref(h.base, cmp.Or(opts.from, opts.to).ConfigID())
	}

	status := http.StatusOK
	switch {
	case opts.from == "" && opts.to == "":
		data.Suggestions = compareSuggestions(picker, h.base)
	case opts.from == "" || opts.to == "":
		// One side named and no run to pair it with: the picker explains.
	default:
		fromDesc := describeRun(opts.from)
		data.ConfigLabel, data.FromRun = fromDesc.ConfigLabel, fromDesc.RunLabel
		data.ToRun = describeRun(opts.to).RunLabel
		level, err := h.computeCompareLevel(r.Context(), opts)
		switch {
		case errors.Is(err, inventory.ErrNotFound):
			data.Error = "One of the runs is gone. Pick another."
		case errors.Is(err, inventory.ErrNotLoaded):
			data.Error = "Both runs must be loaded before they can be compared."
		case err != nil:
			zerolog.Ctx(r.Context()).Error().Err(err).Msg("compare level")
			data.Error = levelReadFailed
			status = http.StatusInternalServerError
		default:
			data.Level = level
			data.Form = level.Nav.Form
		}
	}

	h.renderHTMLStatus(w, r, status, "compare.html", "render compare page", data)
}

func (h *Handlers) renderCompareLevelPartial(w http.ResponseWriter, r *http.Request, opts compareViewOptions) {
	if opts.from == "" || opts.to == "" {
		http.Error(w, "from and to are required", http.StatusBadRequest)

		return
	}
	if !sameConfig(opts.from, opts.to) {
		http.Error(w, "both runs must belong to the same inventory configuration", http.StatusBadRequest)

		return
	}
	level, err := h.computeCompareLevel(r.Context(), opts)
	if err != nil {
		switch {
		case errors.Is(err, inventory.ErrNotFound):
			http.Error(w, "One of the runs is gone. Reload the page to pick another.", http.StatusNotFound)
		case errors.Is(err, inventory.ErrNotLoaded):
			http.Error(w, "Both runs must be loaded before they can be compared.", http.StatusConflict)
		default:
			zerolog.Ctx(r.Context()).Error().Err(err).Msg("compare level partial")
			http.Error(w, levelReadFailed, http.StatusInternalServerError)
		}

		return
	}
	h.renderHTMLPartial(w, r, "compare_level.html", "render compare level partial", level)
}

// compareLevel is a compared level and the classes at its prefix, in
// either run, without a price.
type compareLevel struct {
	inventory.CompareLevelData

	unpriced []string
}

// readCompareLevel reads the level opts asks for and returns the options
// used: a typed prefix is resolved, and a sort by cost needs tier data
// to price.
func (h *Handlers) readCompareLevel(ctx context.Context, opts compareViewOptions) (compareLevel, compareViewOptions, error) {
	if err := ctx.Err(); err != nil {
		return compareLevel{}, opts, fmt.Errorf("compare level: %w", err)
	}
	var data compareLevel
	err := h.manager.WithTwoIndexes(ctx, opts.from, opts.to, func(a, b *indexread.Index) error {
		if opts.typed {
			opts.prefix = inventory.ResolvePrefix(opts.prefix, opts.from.Split().Source, func(p string) bool {
				_, inA := a.Lookup(p)
				_, inB := b.Lookup(p)

				return inA || inB
			})
		}
		if opts.sortBy == inventory.SortColCost && (a.NoStorageClass() || b.NoStorageClass()) {
			opts.sortBy, opts.dir = "", inventory.SortDirDesc
		}
		var err error
		data.CompareLevelData, err = h.levels.CompareLevel(a, b, opts.prefix, opts.query(), h.compareCost())
		if err != nil {
			return fmt.Errorf("compare level: %w", err)
		}
		data.unpriced = h.prices.Unpriced(classesAt(a, opts.prefix), classesAt(b, opts.prefix))

		return nil
	})
	if err != nil {
		return data, opts, fmt.Errorf("compute compare level: %w", err)
	}

	return data, opts, nil
}

// classesAt is a prefix's storage classes, nil when idx doesn't have it.
func classesAt(idx *indexread.Index, prefix string) []indexread.TierBreakdown {
	pos, ok := idx.Lookup(prefix)
	if !ok {
		return nil
	}

	return idx.TierBreakdown(pos)
}

// computeCompareLevel reads one compare level and formats it.
func (h *Handlers) computeCompareLevel(ctx context.Context, opts compareViewOptions) (*CompareLevelView, error) {
	data, opts, err := h.readCompareLevel(ctx, opts)
	if err != nil {
		return nil, err
	}
	view := CompareLevelView{
		Prefix:        opts.prefix,
		PrefixName:    templates.KeyHTML(opts.prefix),
		NotFound:      data.Self.NotFoundInA && data.Self.NotFoundInB,
		Self:          buildCompareSelfView(data.Self),
		HasCost:       !data.Self.NoStorageClassA && !data.Self.NoStorageClassB,
		NoCost:        compareNoCost(data.Self),
		Unpriced:      data.unpriced,
		Status:        CompareStatusCounts(data.Counts),
		HideUnchanged: opts.hideUnchanged,
		TotalChildren: data.Total,
		Pagination:    data.Pagination,
		Children:      make([]CompareChildView, 0, len(data.Children)+1),
	}
	if direct, ok := h.compareDirectRow(data.CompareLevelData, opts.hideUnchanged); ok {
		view.Children = append(view.Children, direct)
	}
	showUnchanged := !opts.hideUnchanged
	pageSize := pageSizeParam(opts.pageSize)
	for i := range data.Children {
		c := &data.Children[i]
		v := buildCompareChildView(c)
		if c.HasChildren {
			v.Href = h.base.CompareLink(string(opts.from), string(opts.to), c.Prefix, pageSize, showUnchanged)
		}
		view.Children = append(view.Children, v)
	}
	q := opts.levelQuery(h.base)
	view.Nav = buildLevelNav(q, rootLabel(opts.from), inventory.CompareSortLinks(opts.sortBy, opts.dir), view.Pagination)
	toggled, swapped := opts, opts
	toggled.hideUnchanged = !opts.hideUnchanged
	swapped.from, swapped.to = opts.to, opts.from
	view.ShowUnchangedURL = toggled.levelQuery(h.base).url(opts.prefix, opts.sortBy, opts.dir, 1)
	view.SwapURL = swapped.levelQuery(h.base).url(opts.prefix, opts.sortBy, opts.dir, 1)
	from, to := opts.from.Split(), opts.to.Split()
	if to.Run < from.Run {
		from, to = to, from
	}
	view.BrowseURL = h.base.BrowseLink(templates.BrowseView{Inventory: opts.to.ConfigID(), Run: to.Run, Since: from.Run}, opts.prefix)
	view.markBig()
	for i := range view.Children {
		c := &view.Children[i]
		c.SizeH, c.ObjectsH, c.CostH = c.Size.HTML(), c.Objects.HTML(), c.Cost.HTML()
	}

	return &view, nil
}

// markBig fills the cells of the page's largest changes.
func (v *CompareLevelView) markBig() {
	cost, size := make([]*templates.Change, len(v.Children)), make([]*templates.Change, len(v.Children))
	for i := range v.Children {
		cost[i], size[i] = &v.Children[i].Cost.Delta, &v.Children[i].Size.Delta
	}
	markBig(cost)
	markBig(size)
}

// compareNoCost says why no costs are compared; "" when they are.
func compareNoCost(self inventory.CompareSelf) string {
	switch {
	case self.NoStorageClassA && self.NoStorageClassB:
		return "No costs: neither run's inventory has a StorageClass column."
	case self.NoStorageClassA:
		return "No costs: the From run's inventory has no StorageClass column."
	case self.NoStorageClassB:
		return "No costs: the To run's inventory has no StorageClass column."
	}

	return ""
}

// compareDirectRow is the row of the objects directly at the level;
// false when neither run has any, or they are the same and unchanged
// rows are hidden.
func (h *Handlers) compareDirectRow(data inventory.CompareLevelData, hideUnchanged bool) (CompareChildView, bool) {
	a, b := data.DirectA, data.DirectB
	if a.ObjectCount == 0 && b.ObjectCount == 0 {
		return CompareChildView{}, false
	}
	child := inventory.CompareChild{
		Objects:    inventory.CompareNumeric{Before: a.ObjectCount, After: b.ObjectCount},
		Bytes:      inventory.CompareNumeric{Before: a.TotalBytes, After: b.TotalBytes},
		CostBefore: h.prices.MonthlyTotal(a.Tiers),
		CostAfter:  h.prices.MonthlyTotal(b.Tiers),
		PricedA:    h.prices.Priced(a.Tiers),
		PricedB:    h.prices.Priced(b.Tiers),
	}
	switch {
	case a.ObjectCount == 0:
		child.Status = inventory.CompareAdded
	case b.ObjectCount == 0:
		child.Status = inventory.CompareRemoved
	case a.Stats != b.Stats || !indexread.TiersEqual(a.Tiers, b.Tiers):
		child.Status = inventory.CompareChanged
	case hideUnchanged:
		return CompareChildView{}, false
	default:
		child.Status = inventory.CompareUnchanged
	}
	v := buildCompareChildView(&child)
	v.Direct = true

	return v, true
}

// levelQuery is the query of this compare view, for its links under
// base. The show_unchanged filter carries over to every link.
func (o compareViewOptions) levelQuery(base templates.BasePath) levelQuery {
	keep := url.Values{paramFrom: {string(o.from)}, paramTo: {string(o.to)}}
	if !o.hideUnchanged {
		keep.Set(paramShowUnchanged, trueLiteral)
	}

	return levelQuery{
		keep:     keep,
		path:     base.Path("/compare"),
		target:   "#compare-target",
		form:     "compare-form",
		prefix:   o.prefix,
		sortBy:   o.sortBy,
		dir:      o.dir,
		pageSize: o.pageSize,
	}
}

// query is the domain form of the compare options.
func (o compareViewOptions) query() inventory.CompareQuery {
	return inventory.CompareQuery{SortBy: o.sortBy, Dir: o.dir, Page: o.page, PageSize: o.pageSize, HideUnchanged: o.hideUnchanged}
}

// compareCost returns the monthly storage cost function CompareLevel
// prices the prefix, the visible rows and (sorting by cost) every child
// with. Each call gets its own tier buffer, reused across the level.
func (h *Handlers) compareCost() inventory.CompareCostFunc {
	var buf []indexread.TierBreakdown

	return func(idx *indexread.Index, pos uint64) (uint64, bool) {
		buf = idx.AppendTierBreakdown(buf[:0], pos)

		return h.prices.MonthlyTotal(buf), h.prices.Priced(buf)
	}
}

func buildCompareSelfView(self inventory.CompareSelf) CompareSelfView {
	inA, inB := !self.NotFoundInA, !self.NotFoundInB

	return CompareSelfView{
		Size:    compareMetric(self.Bytes.Before, self.Bytes.After, inA, inB, templates.Bytes),
		Objects: compareMetric(self.Objects.Before, self.Objects.After, inA, inB, templates.Count),
		Cost:    compareCostMetric(self.CostBefore, self.CostAfter, inA, inB, self.PricedA, self.PricedB),
	}
}

func buildCompareChildView(c *inventory.CompareChild) CompareChildView {
	inA, inB := c.Status != inventory.CompareAdded, c.Status != inventory.CompareRemoved

	return CompareChildView{
		Name:    childName(c.Segment + "/"),
		Status:  c.Status.String(),
		Size:    compareMetric(c.Bytes.Before, c.Bytes.After, inA, inB, templates.Bytes),
		Objects: compareMetric(c.Objects.Before, c.Objects.After, inA, inB, templates.Count),
		Cost:    compareCostMetric(c.CostBefore, c.CostAfter, inA, inB, c.PricedA, c.PricedB),
	}
}

// compareMetric compares before with after; inA and inB say on which
// sides the prefix exists.
func compareMetric(before, after uint64, inA, inB bool, format func(uint64) templates.Quantity) CompareMetric {
	missing := templates.Quantity{Short: missingValueGlyph}
	m := CompareMetric{Before: missing, After: missing}
	if inA {
		m.Before = format(before)
	}
	if inB {
		m.After = format(after)
	}
	m.Delta = templates.ChangeOf(before, after, format)
	switch {
	case !inA && inB:
		m.Change = tagNew
	case inA && !inB:
		m.Change = tagGone
	case inA && inB:
		m.Change = relativeChange(before, after)
	}

	return m
}

// costKnown reports whether a cost can be compared: every side that has
// the prefix is priced.
func costKnown(inA, inB, pricedA, pricedB bool) bool {
	return (inA || inB) && (pricedA || !inA) && (pricedB || !inB)
}

// compareCostMetric is compareMetric for costs, which a side has only
// when it is priced. Without a price on a side that has the prefix, the
// change is unknown.
func compareCostMetric(before, after uint64, inA, inB, pricedA, pricedB bool) CompareMetric {
	m := compareMetric(before, after, inA, inB, templates.Cost)
	unpriced := templates.Quantity{Short: notPriced}
	if inA && !pricedA {
		m.Before, m.Delta, m.Change = unpriced, templates.Change{}, ""
	}
	if inB && !pricedB {
		m.After, m.Delta, m.Change = unpriced, templates.Change{}, ""
	}

	return m
}

// relativeChange is how after relates to before: "+20%", "−13%", or a
// multiple ("×12") past +999%. A change is never said to round to 0% or
// to −100%, and one from zero has no percentage.
func relativeChange(before, after uint64) string {
	if before == 0 || before == after {
		return ""
	}
	const largestPercent = 999
	percent := math.Round((float64(after) - float64(before)) / float64(before) * 100)
	switch {
	case percent > largestPercent:
		return "×" + humanfmt.CountUint64(uint64(math.Round(float64(after)/float64(before))))
	case percent > 0:
		return fmt.Sprintf("+%.0f%%", percent)
	case after > before:
		return "+<1%"
	case percent <= -100 && after > 0:
		return "<−99%"
	case percent < 0:
		return fmt.Sprintf("−%.0f%%", -percent)
	}

	return "−<1%"
}

// sameConfig reports whether two inventory IDs share their first two
// segments. Both inputs must already be 3-part for compare to apply.
func sameConfig(idA, idB inventory.ID) bool {
	a := idA.Split()
	b := idB.Split()

	return a.OK && b.OK && a.Source == b.Source && a.Inventory == b.Inventory
}

// runDescription is the parsed label/run pair produced by describeRun.
type runDescription struct {
	ConfigLabel string
	RunLabel    string
}

// describeRun extracts the configuration label ("<src>/<inv>") and the
// formatted run timestamp from an inventory ID. Returns ("", id) when
// the ID isn't 3-part so the page still renders something sensible.
func describeRun(id inventory.ID) runDescription {
	p := id.Split()
	if !p.OK {
		return runDescription{RunLabel: string(id)}
	}

	return runDescription{ConfigLabel: p.Source + "/" + p.Inventory, RunLabel: humanfmt.RunTimestamp(p.Run)}
}

// CompareLevelAPI returns the same data the Compare page renders, in JSON.
// Same query parameters: from, to, prefix, sort, dir, page, page_size,
// show_unchanged. 400 on mismatched configurations, 404 when either run
// is unregistered, 409 when either isn't loaded.
//
// The API builds the response directly from inventory.CompareLevel rather
// than reusing the page's view types so the JSON carries raw uint64
// counts and microdollar costs — no formatted strings to parse back.
func (h *Handlers) CompareLevelAPI(w http.ResponseWriter, r *http.Request) {
	opts := parseCompareOpts(r.URL.Query())
	if opts.from == "" || opts.to == "" {
		WriteJSONError(w, http.StatusBadRequest, "from and to are required")

		return
	}
	if !sameConfig(opts.from, opts.to) {
		WriteJSONError(w, http.StatusBadRequest, "from and to must belong to the same inventory configuration")

		return
	}

	data, opts, err := h.readCompareLevel(r.Context(), opts)
	if err != nil {
		respondManagerError(w, r, err, "compare level", WriteJSONError)

		return
	}

	WriteJSON(w, http.StatusOK, h.buildCompareAPIResponse(opts, data))
}

// buildCompareAPIResponse turns a CompareLevelData into the JSON payload;
// filtering, sorting and paging already happened in inventory.CompareLevel,
// shared with the HTML view.
func (h *Handlers) buildCompareAPIResponse(opts compareViewOptions, data compareLevel) client.CompareResponse {
	resp := client.CompareResponse{
		From:               string(opts.from),
		To:                 string(opts.to),
		Prefix:             opts.prefix,
		Sort:               opts.sortBy,
		Dir:                opts.dir,
		HideUnchanged:      opts.hideUnchanged,
		DirectFrom:         h.directJSON(data.DirectA),
		DirectTo:           h.directJSON(data.DirectB),
		NotFound:           data.Self.NotFoundInA && data.Self.NotFoundInB,
		NoStorageClassFrom: data.Self.NoStorageClassA,
		NoStorageClassTo:   data.Self.NoStorageClassB,
		UnpricedTiers:      data.unpriced,
		Breadcrumbs:        breadcrumbsJSON(inventory.Breadcrumbs(opts.prefix)),
	}
	resp.Self = h.buildCompareSelfJSON(data.Self)

	resp.StatusCounts = client.CompareStatusCounts(data.Counts)
	resp.TotalChildren = data.Total
	resp.Pagination = paginationFromBrowse(data.Pagination, data.Total)
	resp.Children = make([]client.CompareChild, 0, len(data.Children))
	for i := range data.Children {
		resp.Children = append(resp.Children, h.compareChildJSON(&data.Children[i]))
	}

	return resp
}

func (h *Handlers) directJSON(d indexread.Direct) client.Amount {
	return h.amount(d.Stats, d.Tiers)
}

func (h *Handlers) compareChildJSON(c *inventory.CompareChild) client.CompareChild {
	row := client.CompareChild{
		Segment:       c.Segment,
		Prefix:        c.Prefix,
		Status:        client.CompareStatus(c.Status.String()),
		HasChildren:   c.HasChildren,
		ObjectsBefore: c.Objects.Before,
		ObjectsAfter:  c.Objects.After,
		ObjectsDelta:  c.Objects.Delta,
		BytesBefore:   c.Bytes.Before,
		BytesAfter:    c.Bytes.After,
		BytesDelta:    c.Bytes.Delta,
	}
	if costKnown(c.Status != inventory.CompareAdded, c.Status != inventory.CompareRemoved, c.PricedA, c.PricedB) {
		row.HasCost = true
		row.CostBeforeMicrodollars = c.CostBefore
		row.CostAfterMicrodollars = c.CostAfter
		row.CostDeltaMicrodollars = int64(row.CostAfterMicrodollars) - int64(row.CostBeforeMicrodollars)
	}
	row.APICostBeforeMicrodollars = pricing.ComputePutCost(c.Objects.Before, h.priceTable)
	row.APICostAfterMicrodollars = pricing.ComputePutCost(c.Objects.After, h.priceTable)
	row.APICostDeltaMicrodollars = int64(row.APICostAfterMicrodollars) - int64(row.APICostBeforeMicrodollars)

	return row
}

func (h *Handlers) buildCompareSelfJSON(self inventory.CompareSelf) client.CompareSelf {
	r := client.CompareSelf{
		ObjectsBefore:  self.Objects.Before,
		ObjectsAfter:   self.Objects.After,
		ObjectsDelta:   self.Objects.Delta,
		BytesBefore:    self.Bytes.Before,
		BytesAfter:     self.Bytes.After,
		BytesDelta:     self.Bytes.Delta,
		NotFoundInFrom: self.NotFoundInA,
		NotFoundInTo:   self.NotFoundInB,
	}
	if costKnown(!self.NotFoundInA, !self.NotFoundInB, self.PricedA, self.PricedB) {
		r.HasCost = true
		r.CostBeforeMicrodollars = self.CostBefore
		r.CostAfterMicrodollars = self.CostAfter
		r.CostDeltaMicrodollars = int64(r.CostAfterMicrodollars) - int64(r.CostBeforeMicrodollars)
	}
	r.APICostBeforeMicrodollars = pricing.ComputePutCost(self.Objects.Before, h.priceTable)
	r.APICostAfterMicrodollars = pricing.ComputePutCost(self.Objects.After, h.priceTable)
	r.APICostDeltaMicrodollars = int64(r.APICostAfterMicrodollars) - int64(r.APICostBeforeMicrodollars)

	return r
}

// paginationFromBrowse is p as the API sends it, the page shown of
// total children.
func paginationFromBrowse(p inventory.BrowsePagination, total int) client.Pagination {
	return client.Pagination{
		Page:     p.Page,
		PageSize: p.PageSize,
		Pages:    p.Pages,
		Total:    total,
	}
}

// buildComparePicker collects every StateLoaded inventory into per-config
// optgroups. Configurations with only one loaded run still appear so
// the user sees they're available — comparison just isn't possible
// until a second run is loaded.
func buildComparePicker(all []inventory.Info) ComparePicker {
	groups := map[string]*ComparePickerGroup{}
	for i := range all {
		if all[i].State != inventory.StateLoaded {
			continue
		}
		p := all[i].ID.Split()
		if !p.OK {
			continue
		}
		src, inv, run := p.Source, p.Inventory, p.Run
		config := src + "/" + inv
		g, gok := groups[config]
		if !gok {
			g = &ComparePickerGroup{ConfigLabel: config}
			groups[config] = g
		}
		g.Options = append(g.Options, ComparePickerOption{
			ID:    all[i].ID,
			Label: config + " · " + humanfmt.RunTimestamp(run),
		})
	}
	out := ComparePicker{Groups: make([]ComparePickerGroup, 0, len(groups))}
	for _, g := range groups {
		sort.Slice(g.Options, func(i, j int) bool { return g.Options[i].Label > g.Options[j].Label })
		out.Groups = append(out.Groups, *g)
	}
	slices.SortFunc(out.Groups, func(a, b ComparePickerGroup) int { return strings.Compare(a.ConfigLabel, b.ConfigLabel) })

	return out
}
