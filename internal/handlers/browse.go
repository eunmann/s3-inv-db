package handlers

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/rs/zerolog"
)

// missingValueGlyph is the em-dash rendered in browse/compare cells
// when a metric is unavailable on that side of the comparison.
const missingValueGlyph = "—"

type (
	BrowseCrumb      = inventory.BrowseCrumb
	BrowseChild      = inventory.BrowseChild
	BrowseSortLink   = inventory.BrowseSortLink
	BrowsePagination = inventory.BrowsePagination
)

// BrowseInventoryGroup is one (sourceBucket, inventoryID) configuration
// with all of its loaded runs.
type BrowseInventoryGroup struct {
	ConfigLabel string
	Options     []BrowseInventoryOption
}

// BrowseInventoryOption is one loaded run inside a BrowseInventoryGroup.
// Label is the self-identifying "<src>/<inv> · <run>" string the picker
// shows; Run is the run alone and Href opens it, for the list of runs.
// SizeH and ObjectsH, the run's totals, are set only for that list.
type BrowseInventoryOption struct {
	ID       inventory.ID
	Label    string
	Run      string
	Href     string
	SizeH    string
	ObjectsH string
}

// BrowseLevel is the data the browse_level.html partial renders. Lives
// in the HTTP layer because it composes TierStats and CostEstimate.
type BrowseLevel struct {
	CostEstimate   *CostEstimate
	SortLinks      map[string]BrowseSortLink
	Nav            LevelNav
	ObjectCountH   string
	Sort           string
	InventoryID    inventory.ID
	Prefix         string
	TotalBytesH    string
	Dir            string
	QueryDurationH string
	Breadcrumbs    []BrowseCrumb
	Children       []BrowseChild
	TierBreakdown  []TierStats
	TierRows       []BrowseTierRow
	Pagination     BrowsePagination
	TotalChildren  int
	ObjectCount    uint64
	TotalBytes     uint64
	HasTierData    bool
	NotFound       bool
}

// browseViewOptions bundles the query-string knobs BrowsePage parses so
// the inner render functions don't take 6-positional signatures.
type browseViewOptions struct {
	inventoryID inventory.ID
	prefix      string
	sortBy      string
	dir         string
	page        int
	pageSize    int
}

func parseBrowseOptions(q url.Values) browseViewOptions {
	sortParams := inventory.NormalizeSort(q.Get("sort"), q.Get("dir"))
	pageParams := inventory.NormalizePage(q.Get("page"), q.Get("page_size"))

	return browseViewOptions{
		inventoryID: inventory.ID(q.Get("inventory_id")),
		prefix:      q.Get("prefix"),
		sortBy:      sortParams.Col,
		dir:         sortParams.Dir,
		page:        pageParams.Page,
		pageSize:    pageParams.Size,
	}
}

// BrowsePage serves the full page and the inner level partial at the
// same URL, dispatched via wantsHTMXPartial.
func (h *Handlers) BrowsePage(w http.ResponseWriter, r *http.Request) {
	opts := parseBrowseOptions(r.URL.Query())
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
		"Prefix":          opts.prefix,
	}
	if opts.inventoryID != "" {
		ctx := r.Context()
		var level BrowseLevel
		start := time.Now()
		err := h.manager.WithIndex(opts.inventoryID, func(idx *indexread.Index) error {
			level = h.buildBrowseLevel(ctx, idx, opts)

			return nil
		})
		if err == nil {
			level.QueryDurationH = humanfmt.Duration(time.Since(start))
			finishBrowseHTML(&level, opts, h.base)
			data["InitialLevel"] = level
			h.renderHTML(w, r, "browse.html", "failed to render browse page", data)

			return
		}
		// Not loaded or gone: say so above the list of runs to pick from.
		data["Unavailable"] = true
	}
	h.addRunTotals(zerolog.Ctx(r.Context()), groups)
	h.renderHTML(w, r, "browse.html", "failed to render browse page", data)
}

func (h *Handlers) renderBrowseLevelPartial(w http.ResponseWriter, r *http.Request, opts browseViewOptions) {
	if opts.inventoryID == "" {
		http.Error(w, "inventory_id is required", http.StatusBadRequest)

		return
	}
	ctx := r.Context()
	logger := zerolog.Ctx(ctx)
	var level BrowseLevel
	start := time.Now()
	err := h.manager.WithIndex(opts.inventoryID, func(idx *indexread.Index) error {
		level = h.buildBrowseLevel(ctx, idx, opts)

		return nil
	})
	if err != nil {
		switch {
		case errors.Is(err, inventory.ErrNotFound):
			http.Error(w, "inventory not found", http.StatusNotFound)
		case errors.Is(err, inventory.ErrNotLoaded):
			http.Error(w, "inventory not loaded — build & load it on the Inventories page first", http.StatusConflict)
		default:
			logger.Error().Err(err).Msg("get index")
			http.Error(w, "failed to get index", http.StatusInternalServerError)
		}

		return
	}
	level.QueryDurationH = humanfmt.Duration(time.Since(start))
	finishBrowseHTML(&level, opts, h.base)
	h.renderHTMLPartial(w, r, "browse_level.html", "failed to render browse level", level)
}

// browseSortLabel is a Browse children table column's header.
func browseSortLabel(col string) string {
	if col == inventory.SortColCost {
		return "Est. cost / mo"
	}

	return sortLabel(col)
}

// finishBrowseHTML sets what only the HTML views render: the level's
// links, each row's formatted numbers and cost, and the link of each
// row with children, all under base. The JSON API returns the numbers
// alone.
func finishBrowseHTML(level *BrowseLevel, opts browseViewOptions, base templates.BasePath) {
	q := levelQuery{
		keep:     url.Values{"inventory_id": {string(opts.inventoryID)}},
		path:     base.Path("/browse"),
		target:   "#browse-target",
		prefix:   opts.prefix,
		sortBy:   opts.sortBy,
		dir:      opts.dir,
		pageSize: opts.pageSize,
	}
	level.Nav = buildLevelNav(q, rootLabel(opts.inventoryID), level.SortLinks, browseSortLabel, level.Pagination)
	level.TierRows = browseTierRows(level.TierBreakdown, level.CostEstimate, level.TotalBytes)
	pageSize := pageSizeParam(opts.pageSize)
	for i := range level.Children {
		c := &level.Children[i]
		c.ObjectCountH = humanfmt.CountUint64(c.ObjectCount)
		c.TotalBytesH = humanfmt.BytesUint64(c.TotalBytes)
		c.ShareH, c.ShareWidth = shareOf(c.TotalBytes, level.TotalBytes)
		switch {
		case !level.HasTierData:
			c.MonthlyCostFormatted = missingValueGlyph
		case c.Priced:
			c.MonthlyCostFormatted = pricing.FormatCost(c.MonthlyCostMicrodollars)
		}
		if c.HasChildren {
			c.Href = base.BrowseLink(string(level.InventoryID), c.Prefix, pageSize)
		}
	}
}

// BrowseTierRow is one storage tier of the level's tier breakdown, as
// the HTML view shows it: largest share first.
type BrowseTierRow struct {
	Name         string
	ObjectCountH string
	BytesH       string
	CostH        string
	ShareH       string
	ShareWidth   string
	bytes        uint64
}

// browseTierRows orders the level's tiers by bytes, largest first, each
// with its share of total and, when priced, its cost.
func browseTierRows(tiers []TierStats, cost *CostEstimate, total uint64) []BrowseTierRow {
	rows := make([]BrowseTierRow, 0, len(tiers))
	for _, t := range tiers {
		row := BrowseTierRow{Name: t.TierName, ObjectCountH: t.ObjectCountH, BytesH: t.BytesH, bytes: t.Bytes}
		row.ShareH, row.ShareWidth = shareOf(t.Bytes, total)
		if cost != nil {
			row.CostH = cost.PerTierFormatted[t.TierName]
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

// buildBrowseLevel composes the domain-level prefix view with HTTP-shape
// stats/tier/cost annotations. Pure prefix math lives in the inventory
// package; this method just plumbs index reads + price-table-aware cost
// formatting into the render struct.
func (h *Handlers) buildBrowseLevel(ctx context.Context, idx *indexread.Index, opts browseViewOptions) BrowseLevel {
	inventoryID, prefix, sortBy, dir, pageNum, pageSize := opts.inventoryID, opts.prefix, opts.sortBy, opts.dir, opts.page, opts.pageSize
	level := BrowseLevel{
		InventoryID: inventoryID,
		Prefix:      prefix,
		Breadcrumbs: inventory.Breadcrumbs(prefix),
		HasTierData: idx.HasTierData(),
		Sort:        sortBy,
		Dir:         dir,
		SortLinks:   inventory.SortLinks(sortBy, dir),
	}

	pos, ok := idx.Lookup(prefix)
	if !ok {
		level.NotFound = true

		return level
	}

	stats := idx.Stats(pos)
	level.ObjectCount = stats.ObjectCount
	level.ObjectCountH = humanfmt.CountUint64(stats.ObjectCount)
	level.TotalBytes = stats.TotalBytes
	level.TotalBytesH = humanfmt.BytesUint64(stats.TotalBytes)

	if idx.HasTierData() {
		breakdown := idx.TierBreakdown(pos)
		level.TierBreakdown = assembleTierStats(breakdown)
		level.CostEstimate = h.computeCostEstimate(breakdown, true)
	}

	var cost inventory.CostFunc
	if level.HasTierData {
		// One buffer for the request: sorting by cost prices every child.
		var buf []indexread.TierBreakdown
		cost = func(p uint64) uint64 {
			buf = idx.AppendTierBreakdown(buf[:0], p)

			return h.prices.MonthlyTotal(buf)
		}
	}
	page, err := h.levels.PageChildren(idx, pos, inventory.ChildQuery{SortBy: sortBy, Dir: dir, Page: pageNum, PageSize: pageSize}, cost)
	if err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Msg("browse children")

		return level
	}
	level.TotalChildren = page.Total
	level.Pagination = page.Pagination
	level.Children = make([]BrowseChild, 0, len(page.Positions))
	var tiers []indexread.TierBreakdown
	for _, p := range page.Positions {
		level.Children = append(level.Children, h.browseChild(idx, p, prefix, &tiers))
	}

	return level
}

// browseChild builds the row for one child (numbers only; see
// finishBrowseRowsHTML); only rows on the visible page are built. A child's prefix is its parent's plus its
// segment and a slash (the parent is the prefix the page looked up), and
// its cost is priced from tiers, a buffer reused across the page, with
// the compiled price table.
func (h *Handlers) browseChild(idx *indexread.Index, p uint64, parent string, tiers *[]indexread.TierBreakdown) BrowseChild {
	prefix, segment := idx.ChildPrefix(parent, p)
	stats := idx.Stats(p)
	child := BrowseChild{
		Segment:     segment,
		Prefix:      prefix,
		ObjectCount: stats.ObjectCount,
		TotalBytes:  stats.TotalBytes,
		HasChildren: idx.HasChildren(p),
	}
	if !idx.HasTierData() {
		return child
	}
	*tiers = idx.AppendTierBreakdown((*tiers)[:0], p)
	if len(*tiers) > 0 {
		child.Priced = true
		child.MonthlyCostMicrodollars = h.prices.MonthlyTotal(*tiers)
	}

	return child
}

// BrowseLevelResponse is the JSON shape returned by BrowseLevelAPI.
// Mirrors BrowseLevel but drops the Tailwind/HTML-only fields and
// converts the numeric fields to JSON-tagged structs.
type BrowseLevelResponse struct {
	Stats         PrefixStatsJSON   `json:"stats"`
	InventoryID   inventory.ID      `json:"inventory_id"`
	Prefix        string            `json:"prefix"`
	Sort          string            `json:"sort"`
	Dir           string            `json:"dir"`
	Breadcrumbs   []BrowseCrumbJSON `json:"breadcrumbs"`
	Children      []BrowseChildJSON `json:"children"`
	Pagination    PaginationJSON    `json:"pagination"`
	TotalChildren int               `json:"total_children"`
	NotFound      bool              `json:"not_found,omitempty"`
}

// BrowseCrumbJSON is one breadcrumb entry in the browse path.
type BrowseCrumbJSON struct {
	Label  string `json:"label"`
	Prefix string `json:"prefix"`
}

// PrefixStatsJSON is the aggregated stats at the current prefix.
type PrefixStatsJSON struct {
	CostEstimate  *CostEstimate `json:"cost_estimate,omitempty"`
	TierBreakdown []TierStats   `json:"tier_breakdown,omitempty"`
	ObjectCount   uint64        `json:"object_count"`
	TotalBytes    uint64        `json:"total_bytes"`
	HasTierData   bool          `json:"has_tier_data"`
}

// BrowseChildJSON is one immediate-child prefix.
type BrowseChildJSON struct {
	Segment                 string `json:"segment"`
	Prefix                  string `json:"prefix"`
	ObjectCount             uint64 `json:"object_count"`
	TotalBytes              uint64 `json:"total_bytes"`
	MonthlyCostMicrodollars uint64 `json:"monthly_cost_microdollars,omitempty"`
	HasChildren             bool   `json:"has_children"`
}

// PaginationJSON is the typed pagination block returned by paginated
// list endpoints. Mirrors inventory.BrowsePagination minus the
// First/LastRow human-friendly fields callers can derive themselves.
type PaginationJSON struct {
	Page     int `json:"page"`
	PageSize int `json:"page_size"`
	Pages    int `json:"pages"`
	Total    int `json:"total"`
}

// BrowseLevelAPI returns the same data the Browse page renders, in
// JSON form. Accepts the same query parameters as the page: inventory_id,
// prefix, sort, dir, page, page_size. Returns 400 on missing inventory_id,
// 404 when the inventory isn't registered, 409 when not loaded.
func (h *Handlers) BrowseLevelAPI(w http.ResponseWriter, r *http.Request) {
	opts := parseBrowseOptions(r.URL.Query())
	if opts.inventoryID == "" {
		WriteJSONError(w, http.StatusBadRequest, "inventory_id is required")

		return
	}

	ctx := r.Context()
	var level BrowseLevel
	err := h.manager.WithIndex(opts.inventoryID, func(idx *indexread.Index) error {
		level = h.buildBrowseLevel(ctx, idx, opts)

		return nil
	})
	if err != nil {
		resp := managerErrorStatus(err)
		WriteJSONError(w, resp.Status, resp.Message)

		return
	}

	resp := BrowseLevelResponse{
		InventoryID:   opts.inventoryID,
		Prefix:        opts.prefix,
		Sort:          opts.sortBy,
		Dir:           opts.dir,
		TotalChildren: level.TotalChildren,
		NotFound:      level.NotFound,
		Stats: PrefixStatsJSON{
			ObjectCount:   level.ObjectCount,
			TotalBytes:    level.TotalBytes,
			HasTierData:   level.HasTierData,
			TierBreakdown: level.TierBreakdown,
			CostEstimate:  level.CostEstimate,
		},
		Pagination: PaginationJSON{
			Page:     level.Pagination.Page,
			PageSize: level.Pagination.PageSize,
			Pages:    level.Pagination.Pages,
			Total:    level.TotalChildren,
		},
	}
	for _, b := range level.Breadcrumbs {
		resp.Breadcrumbs = append(resp.Breadcrumbs, BrowseCrumbJSON{Label: b.Label, Prefix: b.Prefix})
	}
	resp.Children = make([]BrowseChildJSON, 0, len(level.Children))
	for i := range level.Children {
		c := &level.Children[i]
		resp.Children = append(resp.Children, BrowseChildJSON{
			Segment:                 c.Segment,
			Prefix:                  c.Prefix,
			ObjectCount:             c.ObjectCount,
			TotalBytes:              c.TotalBytes,
			MonthlyCostMicrodollars: c.MonthlyCostMicrodollars,
			HasChildren:             c.HasChildren,
		})
	}
	WriteJSON(w, http.StatusOK, resp)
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
					o.SizeH = humanfmt.BytesUint64(st.TotalBytes)
					o.ObjectsH = humanfmt.CountUint64(st.ObjectCount)
				}

				return nil
			})
			if err != nil {
				logger.Debug().Err(err).Stringer("id", o.ID).Msg("browse run totals")
			}
		}
	}
}
