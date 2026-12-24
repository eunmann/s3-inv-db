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
	"sort"
	"strconv"
	"strings"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/rs/zerolog"
)

// missingValueGlyph is the em-dash rendered in browse/compare cells
// when a metric is unavailable on that side of the comparison.
const missingValueGlyph = "—"

type (
	BrowseChild      = inventory.BrowseChild
	BrowsePagination = inventory.BrowsePagination
)

// notPriced stands in for the cost of objects whose storage class the
// price table leaves out.
const notPriced = "not priced"

// BrowseInventoryGroup is one (sourceBucket, inventoryID) configuration
// with all of its loaded runs.
type BrowseInventoryGroup struct {
	ConfigLabel string
	Options     []BrowseInventoryOption
}

// BrowseInventoryOption is one loaded run inside a BrowseInventoryGroup.
// Label is the self-identifying "<src>/<inv> · <run>" string the picker
// shows; Run is the run alone and Href opens it, for the list of runs.
// Size and Objects, the run's totals, are set only for that list.
type BrowseInventoryOption struct {
	ID      inventory.ID
	Label   string
	Run     string
	Href    string
	Size    templates.Quantity
	Objects templates.Quantity
}

// BrowseLevel is one level of a run: a prefix's totals and one page of
// its children, as numbers. BrowseLevelView adds what the page shows.
type BrowseLevel struct {
	CostEstimate  *client.CostEstimate
	InventoryID   inventory.ID
	Prefix        string
	Sort          string
	Dir           string
	Children      []BrowseChild
	TierBreakdown []client.TierStats
	Pagination    BrowsePagination
	// Direct is the objects directly at the prefix, which no child holds;
	// nil when they weren't read.
	Direct        *BrowseChild
	TotalChildren int
	ObjectCount   uint64
	TotalBytes    uint64
	HasTierData   bool
	// NoStorageClass: the inventory has no StorageClass column.
	NoStorageClass bool
	NotFound       bool
	// Noncurrent is the noncurrent versions among the objects, nil when
	// unknown.
	Noncurrent *client.Amount
	Coverage   *client.Coverage
	// Before is the level in the run it is compared with, and
	// ChildrenBefore its children, one per child of the page and nil where
	// that run lacks it; both nil without such a run.
	Before         *client.BrowseBefore
	ChildrenBefore []*client.Amount
}

// BrowseLevelView is what the browse_level.html partial renders.
type BrowseLevelView struct {
	Size       templates.Quantity
	Objects    templates.Quantity
	Cost       templates.Quantity
	PrefixName template.HTML
	Nav        LevelNav
	// Unpriced names the storage classes the costs leave out.
	Unpriced []string
	TierRows []BrowseTierRow
	Rows     []BrowseRow
	// DirectURL loads the row of the objects directly at a level too large
	// to read for it before the page.
	DirectURL string
	Level     BrowseLevel
}

// BrowseRow is one row of the children table: a child prefix or, when
// Direct, the objects directly at the level.
type BrowseRow struct {
	Name       template.HTML
	Href       string // set for rows with children
	Size       templates.Quantity
	Objects    templates.Quantity
	Cost       templates.Quantity
	ShareH     string
	ShareWidth string
	Direct     bool
	ShowCost   bool
}

// browseViewOptions bundles the query-string knobs BrowsePage parses so
// the inner render functions don't take 6-positional signatures.
type browseViewOptions struct {
	inventoryID inventory.ID
	compareWith inventory.ID // the JSON API's; empty for none
	prefix      string
	sortBy      string
	dir         string
	page        int
	pageSize    int
	// typed is set when a person may have typed the prefix, which is
	// then resolved (see inventory.ResolvePrefix).
	typed bool
	// direct reads the objects directly at the prefix; view does when the
	// level is small.
	direct, view bool
}

func parseBrowseOptions(q url.Values) browseViewOptions {
	sortParams := inventory.NormalizeSort(q.Get("sort"), q.Get("dir"))
	pageParams := inventory.NormalizePage(q.Get("page"), q.Get("page_size"))

	return browseViewOptions{
		inventoryID: inventory.ID(q.Get(paramInventoryID)),
		compareWith: inventory.ID(q.Get("compare_with")),
		prefix:      typedPrefix(q),
		sortBy:      sortParams.Col,
		dir:         sortParams.Dir,
		page:        pageParams.Page,
		pageSize:    pageParams.Size,
		direct:      q.Get("direct") == trueLiteral,
	}
}

// BrowsePage serves the full page and the inner level partial at the
// same URL, dispatched via wantsHTMXPartial.
func (h *Handlers) BrowsePage(w http.ResponseWriter, r *http.Request) {
	opts := parseBrowseOptions(r.URL.Query())
	opts.typed = true
	if wantsHTMXPartial(r) {
		h.renderBrowseLevelPartial(w, r, opts)

		return
	}
	h.renderBrowsePage(w, r, opts)
}

func (h *Handlers) renderBrowsePage(w http.ResponseWriter, r *http.Request, opts browseViewOptions) {
	groups := groupLoadedInventories(h.manager.List(), h.base)
	data := map[string]any{
		"Title":           "Browse",
		"InventoryGroups": groups,
		"InventoryID":     opts.inventoryID,
		"Form":            opts.levelQuery(h.base).levelForm(),
	}
	if opts.inventoryID != "" {
		view, err := h.browseLevelView(opts)
		switch {
		case err == nil:
			data["InitialLevel"] = view
			data["Form"] = view.Nav.Form
			h.renderHTML(w, r, "browse.html", "failed to render browse page", data)

			return
		case errors.Is(err, inventory.ErrNotFound), errors.Is(err, inventory.ErrNotLoaded):
			// Say so above the list of runs to pick from.
			data["Unavailable"] = true
		default:
			zerolog.Ctx(r.Context()).Error().Err(err).Stringer("id", opts.inventoryID).Msg("browse level")
			data["Error"] = levelReadFailed
			h.renderHTMLStatus(w, r, http.StatusInternalServerError, "browse.html", "failed to render browse page", data)

			return
		}
	}
	h.addRunTotals(zerolog.Ctx(r.Context()), groups)
	h.renderHTML(w, r, "browse.html", "failed to render browse page", data)
}

// levelReadFailed is what a page says about an index it can't read.
const levelReadFailed = "This run's index can't be read, so nothing is shown rather than something wrong. Unload the run and load it again; the server log has the details."

func (h *Handlers) renderBrowseLevelPartial(w http.ResponseWriter, r *http.Request, opts browseViewOptions) {
	if opts.inventoryID == "" {
		http.Error(w, "inventory_id is required", http.StatusBadRequest)

		return
	}
	view, err := h.browseLevelView(opts)
	if err != nil {
		h.browseLevelError(w, r, opts, err)

		return
	}
	h.renderHTMLPartial(w, r, "browse_level.html", "failed to render browse level", view)
}

// browseLevelError answers a partial of a level that can't be read.
func (h *Handlers) browseLevelError(w http.ResponseWriter, r *http.Request, opts browseViewOptions, err error) {
	switch {
	case errors.Is(err, inventory.ErrNotFound):
		http.Error(w, "inventory not found", http.StatusNotFound)
	case errors.Is(err, inventory.ErrNotLoaded):
		http.Error(w, "This run is no longer loaded. Load it on the Inventories page.", http.StatusConflict)
	default:
		zerolog.Ctx(r.Context()).Error().Err(err).Stringer("id", opts.inventoryID).Msg("browse level")
		http.Error(w, levelReadFailed, http.StatusInternalServerError)
	}
}

// levelQuery is the query of this browse view, for its links under base.
func (o browseViewOptions) levelQuery(base templates.BasePath) levelQuery {
	return levelQuery{
		keep:        url.Values{paramInventoryID: {string(o.inventoryID)}},
		path:        base.Path("/browse"),
		target:      "#browse-target",
		form:        "browse-form",
		prefix:      o.prefix,
		sortBy:      o.sortBy,
		dir:         o.dir,
		defaultSort: inventory.SortColSize,
		pageSize:    o.pageSize,
	}
}

// browseLevelView reads the level opts asks for and formats it.
func (h *Handlers) browseLevelView(opts browseViewOptions) (BrowseLevelView, error) {
	opts.view = true
	var level BrowseLevel
	err := h.manager.WithIndex(opts.inventoryID, func(idx *indexread.Index) error {
		var err error
		level, err = h.buildBrowseLevel(idx, opts)

		return err
	})
	if err != nil {
		return BrowseLevelView{}, fmt.Errorf("browse level: %w", err)
	}
	opts.prefix, opts.sortBy, opts.dir = level.Prefix, level.Sort, level.Dir
	view := BrowseLevelView{
		Level:      level,
		PrefixName: templates.KeyHTML(level.Prefix),
		Size:       templates.Bytes(level.TotalBytes),
		Objects:    templates.Count(level.ObjectCount),
	}
	sortLinks := inventory.SortLinks(level.Sort, level.Dir)
	view.Nav = buildLevelNav(opts.levelQuery(h.base), rootLabel(opts.inventoryID), sortLinks, level.Pagination)
	if est := level.CostEstimate; est != nil {
		view.Cost = costLabel(est.TotalMicrodollars, len(est.PerTierMicrodollars) > 0)
		view.Unpriced = est.UnpricedTiers
	}
	view.TierRows = browseTierRows(level.TierBreakdown, level.CostEstimate, level.TotalBytes)

	view.Rows = make([]BrowseRow, 0, len(level.Children)+1)
	switch {
	case level.NotFound:
	case level.Direct == nil:
		view.DirectURL = h.base.Path("/partials/browse/direct?") + url.Values{paramInventoryID: {string(level.InventoryID)}, "prefix": {level.Prefix}}.Encode()
	case level.Direct.ObjectCount > 0:
		view.Rows = append(view.Rows, directRow(level.Direct, level.TotalBytes, level.HasTierData))
	}
	pageSize := pageSizeParam(opts.pageSize)
	for i := range level.Children {
		c := &level.Children[i]
		row := browseRow(c, level.TotalBytes)
		row.Name, row.ShowCost = templates.KeyHTML(c.Segment), level.HasTierData
		if c.HasChildren {
			row.Href = h.base.BrowseLink(string(level.InventoryID), c.Prefix, pageSize)
		}
		view.Rows = append(view.Rows, row)
	}

	return view, nil
}

func browseRow(c *BrowseChild, levelBytes uint64) BrowseRow {
	row := BrowseRow{
		Size:    templates.Bytes(c.TotalBytes),
		Objects: templates.Count(c.ObjectCount),
		Cost:    costLabel(c.MonthlyCostMicrodollars, c.Priced),
	}
	row.ShareH, row.ShareWidth = shareOf(c.TotalBytes, levelBytes)

	return row
}

// directRow is the row of the objects directly at a level.
func directRow(direct *BrowseChild, levelBytes uint64, showCost bool) BrowseRow {
	row := browseRow(direct, levelBytes)
	row.Direct, row.ShowCost = true, showCost

	return row
}

// costLabel is a monthly cost, or that there is no price for it.
func costLabel(microdollars uint64, priced bool) templates.Quantity {
	if !priced {
		return templates.Quantity{Short: notPriced}
	}

	return templates.Cost(microdollars)
}

// BrowseTierRow is one storage class of the level's breakdown, as the
// HTML view shows it: largest share first.
type BrowseTierRow struct {
	Name       string
	Objects    templates.Quantity
	Size       templates.Quantity
	Cost       templates.Quantity
	ShareH     string
	ShareWidth string
	bytes      uint64
}

// browseTierRows orders the level's tiers by bytes, largest first, each
// with its share of total and its cost.
func browseTierRows(tiers []client.TierStats, cost *client.CostEstimate, total uint64) []BrowseTierRow {
	rows := make([]BrowseTierRow, 0, len(tiers))
	for _, t := range tiers {
		row := BrowseTierRow{Name: t.TierName, Objects: templates.Count(t.ObjectCount), Size: templates.Bytes(t.Bytes), bytes: t.Bytes}
		row.ShareH, row.ShareWidth = shareOf(t.Bytes, total)
		if cost != nil {
			micros, priced := cost.PerTierMicrodollars[t.TierName]
			row.Cost = costLabel(micros, priced)
		}
		rows = append(rows, row)
	}
	slices.SortStableFunc(rows, func(a, b BrowseTierRow) int { return cmp.Compare(b.bytes, a.bytes) })

	return rows
}

// shareOf formats part as a share of whole: a label ("42.1%", "<0.1%")
// and a bar width in percent. A share of an empty whole is undefined,
// labelled with missingValueGlyph and drawn as no bar.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func shareOf(part, whole uint64) (string, string) {
	switch {
	case whole == 0:
		return missingValueGlyph, "0"
	case part >= whole:
		return "100%", "100"
	case part == 0:
		return "0%", "0"
	}
	width := strconv.FormatFloat(float64(part)/float64(whole)*100, 'f', 1, 64)
	switch width {
	case "0.0":
		return "<0.1%", width
	case "100.0":
		return ">99.9%", width
	}

	return width + "%", width
}

// buildBrowseLevel reads one level of idx. The level's Prefix, Sort and
// Dir are the ones used: a typed prefix is resolved, and a sort by cost
// needs tier data to price.
func (h *Handlers) buildBrowseLevel(idx *indexread.Index, opts browseViewOptions) (BrowseLevel, error) {
	level := BrowseLevel{
		InventoryID:    opts.inventoryID,
		Prefix:         opts.prefix,
		HasTierData:    idx.HasTierData(),
		NoStorageClass: idx.NoStorageClass(),
		Sort:           opts.sortBy,
		Dir:            opts.dir,
		Coverage:       indexCoverage(idx),
	}
	if opts.typed {
		level.Prefix = inventory.ResolvePrefix(opts.prefix, opts.inventoryID.Split().Source, func(p string) bool {
			_, ok := idx.Lookup(p)

			return ok
		})
	}
	if level.Sort == inventory.SortColCost && !level.HasTierData {
		level.Sort, level.Dir = inventory.SortColSize, inventory.SortDirDesc
	}

	pos, ok := idx.Lookup(level.Prefix)
	if !ok {
		level.NotFound = true

		return level, nil
	}

	stats := idx.Stats(pos)
	level.ObjectCount = stats.ObjectCount
	level.TotalBytes = stats.TotalBytes

	var cost inventory.CostFunc
	level.Noncurrent = h.noncurrentAt(idx, pos)
	if level.HasTierData {
		breakdown := idx.TierBreakdown(pos)
		level.TierBreakdown = assembleTierStats(breakdown)
		level.CostEstimate = h.computeCostEstimate(breakdown, true)
		// One buffer for the request: sorting by cost prices every child.
		var buf []indexread.TierBreakdown
		cost = func(p uint64) uint64 {
			buf = idx.AppendTierBreakdown(buf[:0], p)

			return h.prices.MonthlyTotal(buf)
		}
	}
	page, err := h.levels.PageChildren(idx, pos, inventory.ChildQuery{SortBy: level.Sort, Dir: level.Dir, Page: opts.page, PageSize: opts.pageSize}, cost)
	if err != nil {
		return BrowseLevel{}, fmt.Errorf("browse children: %w", err)
	}
	level.TotalChildren = page.Total
	level.Pagination = page.Pagination
	if opts.direct || opts.view && page.Total < inventory.LevelCacheMinChildren {
		if level.Direct, err = h.browseDirect(idx, pos); err != nil {
			return BrowseLevel{}, err
		}
	}
	level.Children = make([]BrowseChild, 0, len(page.Positions))
	var tiers []indexread.TierBreakdown
	for _, p := range page.Positions {
		level.Children = append(level.Children, h.browseChild(idx, p, level.Prefix, &tiers))
	}

	return level, nil
}

// browseDirect is the objects directly at the prefix at pos. It reads
// every child, once for a large level.
func (h *Handlers) browseDirect(idx *indexread.Index, pos uint64) (*BrowseChild, error) {
	direct, err := h.levels.DirectObjects(idx, pos)
	if err != nil {
		return nil, fmt.Errorf("browse direct objects: %w", err)
	}

	return &BrowseChild{
		ObjectCount:             direct.ObjectCount,
		TotalBytes:              direct.TotalBytes,
		MonthlyCostMicrodollars: h.prices.MonthlyTotal(direct.Tiers),
		Priced:                  h.prices.Priced(direct.Tiers),
	}, nil
}

// BrowseDirectPartial renders the row of the objects directly at a large
// level, which its page asks for on its own; nothing when there are none.
func (h *Handlers) BrowseDirectPartial(w http.ResponseWriter, r *http.Request) {
	opts := parseBrowseOptions(r.URL.Query())
	rows := []BrowseRow{}
	err := h.manager.WithIndex(opts.inventoryID, func(idx *indexread.Index) error {
		pos, ok := idx.Lookup(opts.prefix)
		if !ok {
			return nil
		}
		direct, err := h.browseDirect(idx, pos)
		if err == nil && direct.ObjectCount > 0 {
			rows = append(rows, directRow(direct, idx.Stats(pos).TotalBytes, idx.HasTierData()))
		}

		return err
	})
	if err != nil {
		h.browseLevelError(w, r, opts, err)

		return
	}
	h.renderHTMLPartial(w, r, "browse_rows.html", "failed to render direct objects", rows)
}

// browseChild builds the row for one child; only rows on the visible
// page are built. A child's prefix is its parent's plus its segment and
// a slash (the parent is the prefix the page looked up), and its cost is
// priced from tiers, a buffer reused across the page.
func (h *Handlers) browseChild(idx *indexread.Index, p uint64, parent string, tiers *[]indexread.TierBreakdown) BrowseChild {
	prefix, segment := idx.ChildPrefix(parent, p)
	stats := idx.Stats(p)
	*tiers = idx.AppendTierBreakdown((*tiers)[:0], p)

	return BrowseChild{
		Segment:                 segment,
		Prefix:                  prefix,
		ObjectCount:             stats.ObjectCount,
		TotalBytes:              stats.TotalBytes,
		HasChildren:             idx.HasChildren(p),
		MonthlyCostMicrodollars: h.prices.MonthlyTotal(*tiers),
		Priced:                  h.prices.Priced(*tiers),
	}
}

// readBrowseLevel reads the level opts asks for, beside the run it is
// compared with when there is one.
func (h *Handlers) readBrowseLevel(ctx context.Context, opts browseViewOptions) (BrowseLevel, error) {
	var level BrowseLevel
	read := func(idx *indexread.Index) error {
		var err error
		level, err = h.buildBrowseLevel(idx, opts)

		return err
	}
	var err error
	if opts.compareWith == "" {
		err = h.manager.WithIndex(opts.inventoryID, read)
	} else {
		err = h.manager.WithTwoIndexes(ctx, opts.inventoryID, opts.compareWith, func(idx, other *indexread.Index) error {
			if err := read(idx); err != nil {
				return err
			}

			return h.addBefore(&level, other, opts)
		})
	}
	if err != nil {
		return BrowseLevel{}, fmt.Errorf("browse level: %w", err)
	}

	return level, nil
}

// addBefore looks the level and the page's children up in other, one
// lookup each.
func (h *Handlers) addBefore(level *BrowseLevel, other *indexread.Index, opts browseViewOptions) error {
	level.Before = &client.BrowseBefore{InventoryID: string(opts.compareWith), Coverage: indexCoverage(other), NoStorageClass: other.NoStorageClass()}
	level.ChildrenBefore = make([]*client.Amount, len(level.Children))
	var buf []indexread.TierBreakdown
	held := func(prefix string) *client.Amount {
		pos, ok := other.Lookup(prefix)
		if !ok {
			return nil
		}
		buf = other.AppendTierBreakdown(buf[:0], pos)
		a := h.amount(other.Stats(pos), buf)

		return &a
	}
	level.Before.Prefix = held(level.Prefix)
	if pos, ok := other.Lookup(level.Prefix); ok && opts.direct {
		direct, err := h.levels.DirectObjects(other, pos)
		if err != nil {
			return fmt.Errorf("direct objects: %w", err)
		}
		level.Before.Direct = new(h.directJSON(direct))
	}
	for i := range level.Children {
		level.ChildrenBefore[i] = held(level.Children[i].Prefix)
	}

	return nil
}

// BrowseLevelAPI returns the same data the Browse page renders, in
// JSON form. Accepts the same query parameters as the page: inventory_id,
// prefix, sort, dir, page, page_size, direct=true for the objects in no
// child, and compare_with, another run whose numbers are given beside.
// Returns 400 on missing inventory_id,
// 404 when the inventory isn't registered, 409 when not loaded.
func (h *Handlers) BrowseLevelAPI(w http.ResponseWriter, r *http.Request) {
	opts := parseBrowseOptions(r.URL.Query())
	if opts.inventoryID == "" {
		WriteJSONError(w, http.StatusBadRequest, "inventory_id is required")

		return
	}

	if opts.compareWith != "" && !sameConfig(opts.inventoryID, opts.compareWith) {
		WriteJSONError(w, http.StatusBadRequest, "inventory_id and compare_with must belong to the same inventory configuration")

		return
	}

	level, err := h.readBrowseLevel(r.Context(), opts)
	if err != nil {
		respondManagerError(w, r, err, "browse level", WriteJSONError)

		return
	}

	resp := client.BrowseResponse{
		InventoryID:   string(opts.inventoryID),
		Prefix:        level.Prefix,
		Sort:          level.Sort,
		Dir:           level.Dir,
		TotalChildren: level.TotalChildren,
		NotFound:      level.NotFound,
		Stats: client.BrowseStats{
			ObjectCount:    level.ObjectCount,
			TotalBytes:     level.TotalBytes,
			HasTierData:    level.HasTierData,
			NoStorageClass: level.NoStorageClass,
			TierBreakdown:  level.TierBreakdown,
			CostEstimate:   level.CostEstimate,
			Noncurrent:     level.Noncurrent,
		},
		Coverage:    level.Coverage,
		Before:      level.Before,
		Breadcrumbs: breadcrumbsJSON(inventory.Breadcrumbs(level.Prefix)),
		Pagination:  paginationFromBrowse(level.Pagination, level.TotalChildren),
	}
	if d := level.Direct; d != nil {
		resp.Direct = &client.Amount{ObjectCount: d.ObjectCount, TotalBytes: d.TotalBytes, MonthlyCostMicrodollars: d.MonthlyCostMicrodollars}
	}
	resp.Children = make([]client.BrowseChild, 0, len(level.Children))
	for i := range level.Children {
		c := &level.Children[i]
		child := client.BrowseChild{
			Segment:                 c.Segment,
			Prefix:                  c.Prefix,
			ObjectCount:             c.ObjectCount,
			TotalBytes:              c.TotalBytes,
			MonthlyCostMicrodollars: c.MonthlyCostMicrodollars,
			HasChildren:             c.HasChildren,
		}
		if level.Before != nil {
			child.Before = level.ChildrenBefore[i]
		}
		resp.Children = append(resp.Children, child)
	}
	WriteJSON(w, http.StatusOK, resp)
}

// breadcrumbsJSON is crumbs as the API sends them; nil for none.
func breadcrumbsJSON(crumbs []inventory.BrowseCrumb) []client.Breadcrumb {
	if len(crumbs) == 0 {
		return nil
	}
	out := make([]client.Breadcrumb, 0, len(crumbs))
	for _, b := range crumbs {
		out = append(out, client.Breadcrumb{Label: b.Label, Prefix: b.Prefix})
	}

	return out
}

// groupLoadedInventories splits the manager's inventory list into one
// BrowseInventoryGroup per configuration, keeping only StateLoaded runs.
// Groups are sorted alphabetically by ConfigLabel; runs inside each
// group come back newest-first (ISO run timestamps sort lexicographically).
//
// Composite IDs that don't split into the expected 3 parts (legacy
// 2-part entries or hand-registered inventories) collapse into a
// single "Other" group so they remain selectable. Each run's link is
// under base.
func groupLoadedInventories(all []inventory.Info, base templates.BasePath) []BrowseInventoryGroup {
	groups := map[string]*BrowseInventoryGroup{}
	for i := range all {
		if all[i].State != inventory.StateLoaded {
			continue
		}
		label, opt := splitForGroup(all[i], base)
		g, ok := groups[label]
		if !ok {
			g = &BrowseInventoryGroup{ConfigLabel: label}
			groups[label] = g
		}
		g.Options = append(g.Options, opt)
	}
	out := make([]BrowseInventoryGroup, 0, len(groups))
	for _, g := range groups {
		sort.Slice(g.Options, func(i, j int) bool {
			// Within a group every Label has the same config prefix so
			// lex-descending sorts by run timestamp newest-first.
			return g.Options[i].Label > g.Options[j].Label
		})
		out = append(out, *g)
	}
	slices.SortFunc(out, func(a, b BrowseInventoryGroup) int { return strings.Compare(a.ConfigLabel, b.ConfigLabel) })

	return out
}

func splitForGroup(info inventory.Info, base templates.BasePath) (string, BrowseInventoryOption) {
	href := base.BrowseLink(string(info.ID), "", "")
	if p := info.ID.Split(); p.OK {
		config := p.Source + "/" + p.Inventory
		run := humanfmt.RunTimestamp(p.Run)

		return config, BrowseInventoryOption{ID: info.ID, Label: config + " · " + run, Run: run, Href: href}
	}

	return "Other", BrowseInventoryOption{ID: info.ID, Label: info.Name, Run: info.Name, Href: href}
}

// addRunTotals sets each listed run's size and object count from its
// root. Peek, not WithIndex: listing the runs isn't a use of each, and
// touching every one would reorder the eviction LRU.
func (h *Handlers) addRunTotals(logger *zerolog.Logger, groups []BrowseInventoryGroup) {
	for gi := range groups {
		for oi := range groups[gi].Options {
			o := &groups[gi].Options[oi]
			err := h.manager.Peek(o.ID, func(idx *indexread.Index) error {
				if pos, ok := idx.Lookup(""); ok {
					st := idx.Stats(pos)
					o.Size = templates.Bytes(st.TotalBytes)
					o.Objects = templates.Count(st.ObjectCount)
				}

				return nil
			})
			if err != nil {
				logger.Debug().Err(err).Stringer("id", o.ID).Msg("browse run totals")
			}
		}
	}
}
