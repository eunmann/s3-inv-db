package handlers

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"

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
// Picker drives the "from" dropdown and lists every loaded run. ToPicker
// drives the "to" dropdown: when From is empty it mirrors Picker, but
// once From is chosen it narrows to the runs belonging to the same
// inventory configuration so the user can't pick a structurally
// incompatible pair.
type ComparePageData struct {
	Partial     ComparePartialData
	Level       *CompareLevelView
	Title       string
	From        inventory.ID
	To          inventory.ID
	ConfigLabel string
	FromRun     string
	ToRun       string
	Prefix      string
	Error       string
	// Note says which run was picked for the side the request left
	// out, when that wasn't the obvious neighbour.
	Note string
	// Suggestions are the one-click comparisons the empty page offers.
	Suggestions []CompareSuggestion
	Picker      ComparePicker
	ToPicker    ComparePicker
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
// named alone that isn't loaded is dropped and flagged unavailable. A
// request naming both or neither is returned as it came.
func resolveCompareSides(picker ComparePicker, from, to inventory.ID) compareSides {
	s := compareSides{from: from, to: to}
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
		s.singleRun = true

		return s
	}
	run := describeRun(given).RunLabel
	switch {
	case from != "" && i > 0:
		s.to = opts[i-1].ID
	case from != "":
		s.from, s.to = opts[1].ID, given
		s.note = run + " is the newest loaded run, so it is compared with the run before it."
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

// ComparePartialData carries the compare_level partial's inputs. Used for
// both the htmx-driven swap and the initial full-page render so the
// partial template has one stable shape.
type ComparePartialData struct {
	Level  *CompareLevelView
	Prefix string
}

// CompareLevelView is the rendered comparison at one prefix.
type CompareLevelView struct {
	SortLinks map[string]inventory.BrowseSortLink
	Nav       LevelNav
	// ShowUnchangedURL is the link toggling the show_unchanged filter.
	ShowUnchangedURL string
	Sort             string
	Dir              string
	QueryDurationH   string
	Self             CompareSelfView
	Children         []CompareChildView
	Pagination       BrowsePagination
	Status           CompareStatusCounts
	TotalChildren    int
	HideUnchanged    bool
	NotFound         bool
}

// CompareStatusCounts summarises the change set at this prefix.
type CompareStatusCounts struct {
	Added, Removed, Changed, Unchanged int
}

// CompareSelfView is the prefix-level summary card.
type CompareSelfView struct {
	BytesDeltaH    string
	BytesPct       string
	ObjectsAfterH  string
	ObjectsDeltaH  string
	ObjectsPct     string
	Prefix         string
	BytesBeforeH   string
	BytesAfterH    string
	ObjectsBeforeH string
	CostBeforeH    string
	CostAfterH     string
	CostDeltaH     string
	CostPct        string
	ObjectsSign    int
	CostSign       int
	BytesSign      int
	HasCost        bool
}

// CompareChildView is one row in the children table.
type CompareChildView struct {
	BytesDeltaH    string
	CostPct        string
	Status         string
	ObjectsBeforeH string
	ObjectsAfterH  string
	ObjectsDeltaH  string
	ObjectsPct     string
	Segment        string
	BytesBeforeH   string
	BytesAfterH    string
	Prefix         string
	Href           string // drill-down link's URL, for rows with children
	CostDeltaH     string
	CostAfterH     string
	CostBeforeH    string
	BytesPct       string
	BytesSign      int
	CostSign       int
	ObjectsSign    int
	HasCost        bool
	HasChildren    bool
}

// ComparePage renders the comparison page. Same URL serves the full page
// or the inner level partial dispatched via wantsHTMXPartial, matching
// the Browse handler's pattern.
func (h *Handlers) ComparePage(w http.ResponseWriter, r *http.Request) {
	opts := parseCompareOpts(r.URL.Query())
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
}

func (h *Handlers) renderCompareFullPage(w http.ResponseWriter, r *http.Request, opts compareViewOptions) {
	picker := buildComparePicker(h.manager.List())
	sides := resolveCompareSides(picker, opts.from, opts.to)
	opts.from, opts.to = sides.from, sides.to
	data := ComparePageData{
		Title:       "Compare runs",
		Picker:      picker,
		ToPicker:    filterComparePickerByConfig(picker, opts.from),
		From:        opts.from,
		To:          opts.to,
		Prefix:      opts.prefix,
		Note:        sides.note,
		SingleRun:   sides.singleRun,
		Unavailable: sides.unavailable,
	}

	switch {
	case opts.from == "" && opts.to == "":
		data.Suggestions = compareSuggestions(picker, h.base)
	case opts.from == "" || opts.to == "":
		// One side named and no run to pair it with: the picker explains.
	case !sameConfig(opts.from, opts.to):
		data.Error = "Both runs must belong to the same inventory configuration."
	default:
		fromDesc := describeRun(opts.from)
		data.ConfigLabel, data.FromRun = fromDesc.ConfigLabel, fromDesc.RunLabel
		data.ToRun = describeRun(opts.to).RunLabel
		level, err := h.computeCompareLevel(r.Context(), opts)
		switch {
		case errors.Is(err, inventory.ErrNotFound):
			data.Error = "One of the runs is no longer registered. Refresh the Inventories page."
		case errors.Is(err, inventory.ErrNotLoaded):
			data.Error = "Both runs must be loaded before they can be compared."
		case err != nil:
			zerolog.Ctx(r.Context()).Error().Err(err).Msg("compare level")
			data.Error = "Failed to compute the comparison. See server logs for details."
		default:
			data.Level = level
			data.Partial = ComparePartialData{Prefix: opts.prefix, Level: level}
		}
	}

	h.renderHTML(w, r, "compare.html", "render compare page", data)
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
			http.Error(w, "one of the runs is no longer registered", http.StatusNotFound)
		case errors.Is(err, inventory.ErrNotLoaded):
			http.Error(w, "both runs must be loaded before they can be compared", http.StatusConflict)
		default:
			zerolog.Ctx(r.Context()).Error().Err(err).Msg("compare level partial")
			http.Error(w, "failed to compute comparison", http.StatusInternalServerError)
		}

		return
	}
	view := ComparePartialData{Prefix: opts.prefix, Level: level}
	h.renderHTMLPartial(w, r, "compare_level.html", "render compare level partial", view)
}

// computeCompareLevel borrows both indexes and assembles the rendered view
// with cost deltas, signs, and human-formatted numbers. Filters, sorts,
// and paginates the children before returning so the caller doesn't
// have to. Honors ctx at entry, after the index walk, and periodically
// during view-construction so a cancelled request can bail without
// running through pagination on a discarded result.
func (h *Handlers) computeCompareLevel(ctx context.Context, opts compareViewOptions) (*CompareLevelView, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("compare level: %w", err)
	}
	start := time.Now()
	var data inventory.CompareLevelData
	err := h.manager.WithTwoIndexes(ctx, opts.from, opts.to, func(a, b *indexread.Index) error {
		data = h.levels.CompareLevel(a, b, opts.prefix, opts.query(), h.compareCost())

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("compute compare level: %w", err)
	}
	view := CompareLevelView{
		NotFound:      data.Self.NotFoundInA && data.Self.NotFoundInB,
		Self:          h.buildCompareSelfView(data.Self),
		Status:        CompareStatusCounts(data.Counts),
		HideUnchanged: opts.hideUnchanged,
		Sort:          opts.sortBy,
		Dir:           opts.dir,
		SortLinks:     inventory.CompareSortLinks(opts.sortBy, opts.dir),
		TotalChildren: data.Total,
		Pagination:    data.Pagination,
		Children:      make([]CompareChildView, 0, len(data.Children)),
	}
	showUnchanged := !opts.hideUnchanged
	pageSize := pageSizeParam(opts.pageSize)
	for i := range data.Children {
		v := h.buildCompareChildView(&data.Children[i])
		if v.HasChildren {
			v.Href = h.base.CompareLink(string(opts.from), string(opts.to), v.Prefix, pageSize, showUnchanged)
		}
		view.Children = append(view.Children, v)
	}
	q := opts.levelQuery(h.base)
	view.Nav = buildLevelNav(q, rootLabel(opts.from), view.SortLinks, sortLabel, view.Pagination)
	toggle := q
	toggle.keep = url.Values{paramFrom: {string(opts.from)}, paramTo: {string(opts.to)}}
	if !showUnchanged {
		toggle.keep.Set("show_unchanged", trueLiteral)
	}
	view.ShowUnchangedURL = toggle.url(opts.prefix, opts.sortBy, opts.dir, 1)
	view.QueryDurationH = humanfmt.Duration(time.Since(start))

	return &view, nil
}

// levelQuery is the query of this compare view, for its links under
// base. The show_unchanged filter carries over to every link.
func (o compareViewOptions) levelQuery(base templates.BasePath) levelQuery {
	keep := url.Values{paramFrom: {string(o.from)}, paramTo: {string(o.to)}}
	if !o.hideUnchanged {
		keep.Set("show_unchanged", trueLiteral)
	}

	return levelQuery{
		keep:     keep,
		path:     base.Path("/compare"),
		target:   "#compare-target",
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

	return func(idx *indexread.Index, pos uint64) uint64 {
		buf = idx.AppendTierBreakdown(buf[:0], pos)

		return h.prices.MonthlyTotal(buf)
	}
}

func (h *Handlers) buildCompareSelfView(self inventory.CompareSelf) CompareSelfView {
	v := CompareSelfView{
		Prefix:         self.Prefix,
		ObjectsBeforeH: numericLabel(self.Objects.Before, self.NotFoundInA, humanfmt.CountUint64),
		ObjectsAfterH:  numericLabel(self.Objects.After, self.NotFoundInB, humanfmt.CountUint64),
		BytesBeforeH:   numericLabel(self.Bytes.Before, self.NotFoundInA, humanfmt.BytesUint64),
		BytesAfterH:    numericLabel(self.Bytes.After, self.NotFoundInB, humanfmt.BytesUint64),
	}
	objDelta := formatDelta(self.Objects.Before, self.Objects.After, self.Objects.Delta, humanfmt.CountUint64)
	v.ObjectsDeltaH, v.ObjectsPct, v.ObjectsSign = objDelta.DeltaH, objDelta.Pct, objDelta.Sign
	bDelta := formatDelta(self.Bytes.Before, self.Bytes.After, self.Bytes.Delta, humanfmt.BytesUint64)
	v.BytesDeltaH, v.BytesPct, v.BytesSign = bDelta.DeltaH, bDelta.Pct, bDelta.Sign
	if self.HasTierDataA || self.HasTierDataB {
		v.HasCost = true
		costBefore, costAfter := self.CostBefore, self.CostAfter
		v.CostBeforeH = pricing.FormatCost(costBefore)
		v.CostAfterH = pricing.FormatCost(costAfter)
		cDelta := formatCostDelta(costBefore, costAfter)
		v.CostDeltaH, v.CostPct, v.CostSign = cDelta.DeltaH, cDelta.Pct, cDelta.Sign
	}

	return v
}

func (h *Handlers) buildCompareChildView(c *inventory.CompareChild) CompareChildView {
	v := CompareChildView{
		Segment:        c.Segment,
		Prefix:         c.Prefix,
		Status:         c.Status.String(),
		HasChildren:    c.HasChildren,
		ObjectsBeforeH: numericLabel(c.Objects.Before, c.Status == inventory.CompareAdded, humanfmt.CountUint64),
		ObjectsAfterH:  numericLabel(c.Objects.After, c.Status == inventory.CompareRemoved, humanfmt.CountUint64),
		BytesBeforeH:   numericLabel(c.Bytes.Before, c.Status == inventory.CompareAdded, humanfmt.BytesUint64),
		BytesAfterH:    numericLabel(c.Bytes.After, c.Status == inventory.CompareRemoved, humanfmt.BytesUint64),
	}
	objDelta := formatDelta(c.Objects.Before, c.Objects.After, c.Objects.Delta, humanfmt.CountUint64)
	v.ObjectsDeltaH, v.ObjectsPct, v.ObjectsSign = objDelta.DeltaH, objDelta.Pct, objDelta.Sign
	bDelta := formatDelta(c.Bytes.Before, c.Bytes.After, c.Bytes.Delta, humanfmt.BytesUint64)
	v.BytesDeltaH, v.BytesPct, v.BytesSign = bDelta.DeltaH, bDelta.Pct, bDelta.Sign
	if c.HasCost {
		v.HasCost = true
		costBefore, costAfter := c.CostBefore, c.CostAfter
		v.CostBeforeH = pricing.FormatCost(costBefore)
		v.CostAfterH = pricing.FormatCost(costAfter)
		cDelta := formatCostDelta(costBefore, costAfter)
		v.CostDeltaH, v.CostPct, v.CostSign = cDelta.DeltaH, cDelta.Pct, cDelta.Sign
	}

	return v
}

// numericLabel formats a uint64 with humanfmt unless the prefix was
// missing on that side, in which case the cell shows "—".
func numericLabel(n uint64, missing bool, fn func(uint64) string) string {
	if missing {
		return missingValueGlyph
	}

	return fn(n)
}

// DeltaParts is the formatted-delta triple shared by Browse/Compare:
// the rendered delta string ("+200K"), the percentage label ("+20%"),
// and the sign (-1/0/+1) for template styling.
type DeltaParts struct {
	DeltaH string
	Pct    string
	Sign   int
}

// formatDelta returns ("+200K", "+20%", +1) style triples. A zero
// delta returns ("±0", "", 0) so the template can hide the percentage.
func formatDelta(before, after uint64, delta int64, fn func(uint64) string) DeltaParts {
	switch {
	case delta > 0:
		return DeltaParts{DeltaH: "+" + fn(uint64(delta)), Pct: pctChange(before, after), Sign: 1}
	case delta < 0:
		return DeltaParts{DeltaH: "−" + fn(uint64(-delta)), Pct: pctChange(before, after), Sign: -1}
	default:
		return DeltaParts{DeltaH: "±0"}
	}
}

func formatCostDelta(before, after uint64) DeltaParts {
	switch {
	case after > before:
		return DeltaParts{DeltaH: "+" + pricing.FormatCost(after-before), Pct: pctChange(before, after), Sign: 1}
	case after < before:
		return DeltaParts{DeltaH: "−" + pricing.FormatCost(before-after), Pct: pctChange(before, after), Sign: -1}
	default:
		return DeltaParts{DeltaH: "±0"}
	}
}

// pctChange returns "+20%" or "−13%". When the before-value is zero
// the percentage is undefined; we render "new" / "gone" instead.
func pctChange(before, after uint64) string {
	switch {
	case before == 0 && after > 0:
		return "new"
	case before > 0 && after == 0:
		return "gone"
	case before == 0:
		return ""
	}
	pct := float64(int64(after)-int64(before)) / float64(before) * 100
	// A change that rounds to 0% still changed: say "<1%", never "-0%".
	// The minus is U+2212, as in the deltas beside it.
	rounded := math.Round(pct)
	switch {
	case rounded > 0:
		return fmt.Sprintf("+%.0f%%", rounded)
	case pct > 0:
		return "+<1%"
	case rounded < 0:
		return fmt.Sprintf("−%.0f%%", -rounded)
	case pct < 0:
		return "−<1%"
	}

	return "0%"
}

func absInt64(v int64) uint64 {
	if v < 0 {
		return uint64(-v)
	}

	return uint64(v)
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

// CompareLevelResponse is the JSON shape returned by CompareLevelAPI. Carries
// the same numeric facts the Compare page renders but drops the Tailwind/
// HTML-only fields and keeps raw int64 deltas so clients can format
// however they like.
type CompareLevelResponse struct {
	Sort          string                  `json:"sort"`
	To            inventory.ID            `json:"to"`
	Prefix        string                  `json:"prefix"`
	From          inventory.ID            `json:"from"`
	Dir           string                  `json:"dir"`
	Breadcrumbs   []BrowseCrumbJSON       `json:"breadcrumbs"`
	Children      []CompareChildResponse  `json:"children"`
	Self          CompareSelfResponse     `json:"self"`
	StatusCounts  CompareStatusCountsJSON `json:"status_counts"`
	Pagination    PaginationJSON          `json:"pagination"`
	TotalChildren int                     `json:"total_children"`
	HideUnchanged bool                    `json:"hide_unchanged"`
	NotFound      bool                    `json:"not_found,omitempty"`
}

// CompareSelfResponse is the prefix-level before/after triple.
type CompareSelfResponse struct {
	CostDeltaMicrodollars     int64  `json:"cost_delta_microdollars,omitempty"`
	APICostBeforeMicrodollars uint64 `json:"api_cost_before_microdollars"`
	ObjectsDelta              int64  `json:"objects_delta"`
	BytesBefore               uint64 `json:"bytes_before"`
	BytesAfter                uint64 `json:"bytes_after"`
	BytesDelta                int64  `json:"bytes_delta"`
	ObjectsAfter              uint64 `json:"objects_after"`
	CostAfterMicrodollars     uint64 `json:"cost_after_microdollars,omitempty"`
	APICostDeltaMicrodollars  int64  `json:"api_cost_delta_microdollars"`
	ObjectsBefore             uint64 `json:"objects_before"`
	CostBeforeMicrodollars    uint64 `json:"cost_before_microdollars,omitempty"`
	APICostAfterMicrodollars  uint64 `json:"api_cost_after_microdollars"`
	HasCost                   bool   `json:"has_cost"`
	NotFoundInFrom            bool   `json:"not_found_in_from,omitempty"`
	NotFoundInTo              bool   `json:"not_found_in_to,omitempty"`
}

// CompareChildResponse is one row in the children comparison.
type CompareChildResponse struct {
	Segment                   string `json:"segment"`
	Prefix                    string `json:"prefix"`
	Status                    string `json:"status"`
	BytesAfter                uint64 `json:"bytes_after"`
	CostDeltaMicrodollars     int64  `json:"cost_delta_microdollars,omitempty"`
	ObjectsAfter              uint64 `json:"objects_after"`
	ObjectsDelta              int64  `json:"objects_delta"`
	BytesBefore               uint64 `json:"bytes_before"`
	APICostDeltaMicrodollars  int64  `json:"api_cost_delta_microdollars"`
	BytesDelta                int64  `json:"bytes_delta"`
	APICostAfterMicrodollars  uint64 `json:"api_cost_after_microdollars"`
	CostBeforeMicrodollars    uint64 `json:"cost_before_microdollars,omitempty"`
	CostAfterMicrodollars     uint64 `json:"cost_after_microdollars,omitempty"`
	ObjectsBefore             uint64 `json:"objects_before"`
	APICostBeforeMicrodollars uint64 `json:"api_cost_before_microdollars"`
	HasCost                   bool   `json:"has_cost"`
	HasChildren               bool   `json:"has_children"`
}

// CompareStatusCountsJSON mirrors CompareStatusCounts with JSON tags.
type CompareStatusCountsJSON struct {
	Added     int `json:"added"`
	Removed   int `json:"removed"`
	Changed   int `json:"changed"`
	Unchanged int `json:"unchanged"`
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

	var data inventory.CompareLevelData
	err := h.manager.WithTwoIndexes(r.Context(), opts.from, opts.to, func(a, b *indexread.Index) error {
		data = h.levels.CompareLevel(a, b, opts.prefix, opts.query(), h.compareCost())

		return nil
	})
	if err != nil {
		resp := managerErrorStatus(err)
		WriteJSONError(w, resp.Status, resp.Message)

		return
	}

	WriteJSON(w, http.StatusOK, h.buildCompareAPIResponse(opts, data))
}

// buildCompareAPIResponse turns a CompareLevelData into the JSON payload;
// filtering, sorting and paging already happened in inventory.CompareLevel,
// shared with the HTML view.
func (h *Handlers) buildCompareAPIResponse(opts compareViewOptions, data inventory.CompareLevelData) CompareLevelResponse {
	resp := CompareLevelResponse{
		From:          opts.from,
		To:            opts.to,
		Prefix:        opts.prefix,
		Sort:          opts.sortBy,
		Dir:           opts.dir,
		HideUnchanged: opts.hideUnchanged,
		NotFound:      data.Self.NotFoundInA && data.Self.NotFoundInB,
	}
	for _, b := range inventory.Breadcrumbs(opts.prefix) {
		resp.Breadcrumbs = append(resp.Breadcrumbs, BrowseCrumbJSON{Label: b.Label, Prefix: b.Prefix})
	}
	resp.Self = h.buildCompareSelfJSON(data.Self)

	resp.StatusCounts = CompareStatusCountsJSON(data.Counts)
	resp.TotalChildren = data.Total
	resp.Pagination = paginationFromBrowse(data.Pagination, data.Total)
	resp.Children = make([]CompareChildResponse, 0, len(data.Children))
	for i := range data.Children {
		resp.Children = append(resp.Children, h.compareChildJSON(&data.Children[i]))
	}

	return resp
}

func (h *Handlers) compareChildJSON(c *inventory.CompareChild) CompareChildResponse {
	row := CompareChildResponse{
		Segment:       c.Segment,
		Prefix:        c.Prefix,
		Status:        c.Status.String(),
		HasChildren:   c.HasChildren,
		ObjectsBefore: c.Objects.Before,
		ObjectsAfter:  c.Objects.After,
		ObjectsDelta:  c.Objects.Delta,
		BytesBefore:   c.Bytes.Before,
		BytesAfter:    c.Bytes.After,
		BytesDelta:    c.Bytes.Delta,
	}
	if c.HasCost {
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

func (h *Handlers) buildCompareSelfJSON(self inventory.CompareSelf) CompareSelfResponse {
	r := CompareSelfResponse{
		ObjectsBefore:  self.Objects.Before,
		ObjectsAfter:   self.Objects.After,
		ObjectsDelta:   self.Objects.Delta,
		BytesBefore:    self.Bytes.Before,
		BytesAfter:     self.Bytes.After,
		BytesDelta:     self.Bytes.Delta,
		NotFoundInFrom: self.NotFoundInA,
		NotFoundInTo:   self.NotFoundInB,
	}
	if self.HasTierDataA || self.HasTierDataB {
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

// paginationFromBrowse converts the domain pagination into the JSON
// shape — keeps the field names aligned with PaginationJSON.
func paginationFromBrowse(p inventory.BrowsePagination, total int) PaginationJSON {
	return PaginationJSON{
		Page:     p.Page,
		PageSize: p.PageSize,
		Pages:    p.Pages,
		Total:    total,
	}
}

// filterComparePickerByConfig narrows a picker to runs whose ID belongs
// to the same configuration as `from`. Returns the full picker when
// `from` is empty or unparseable so the "to" dropdown still lists every
// loadable run before the user picks a baseline.
func filterComparePickerByConfig(picker ComparePicker, from inventory.ID) ComparePicker {
	if from == "" {
		return picker
	}
	p := from.Split()
	if !p.OK {
		return picker
	}
	wantLabel := p.Source + "/" + p.Inventory
	for _, g := range picker.Groups {
		if g.ConfigLabel == wantLabel {
			return ComparePicker{Groups: []ComparePickerGroup{g}}
		}
	}

	return ComparePicker{}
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
