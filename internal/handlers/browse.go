package handlers

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
)

// missingValueGlyph is the em-dash rendered in browse/compare cells
// when a metric is unavailable on that side of the comparison.
const missingValueGlyph = "—"

// What a prefix only one of two runs has is called.
const (
	tagNew  = "new"
	tagGone = "gone"
)

type (
	BrowseChild      = inventory.BrowseChild
	BrowsePagination = inventory.BrowsePagination
)

// maxMatches is the most prefixes listed for one the run lacks.
const maxMatches = 50

// notPriced stands in for the cost of objects whose storage class the
// price table leaves out.
const notPriced = "not priced"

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
	// nil when they weren't asked for.
	Direct        *BrowseChild
	TotalChildren int
	ObjectCount   uint64
	TotalBytes    uint64
	HasTierData   bool
	// NoStorageClass: the inventory has no StorageClass column.
	NoStorageClass bool
	NotFound       bool
	// Matches are prefixes a missing one may have meant.
	Matches []string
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
	// direct reads the objects directly at the prefix.
	direct bool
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

// levelReadFailed is what a page says about an index it can't read.
const levelReadFailed = "This run's index can't be read, so nothing is shown rather than something wrong. Unload the run and load it again; the server log has the details."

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
		found, err := idx.MatchPrefix(level.Prefix, maxMatches)
		if err != nil {
			return BrowseLevel{}, fmt.Errorf("match prefix: %w", err)
		}
		level.NotFound, level.Matches = true, found.Prefixes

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
	if opts.direct {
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
	level.Before.UnpricedTiers = h.prices.Unpriced(buf)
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
		Matches:       level.Matches,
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
