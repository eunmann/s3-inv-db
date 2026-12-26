package handlers

import (
	"context"
	"fmt"
	"net/http"
	"net/url"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
)

// browseChildren reads only the children of the level t asks for.
func (h *Handlers) browseChildren(ctx context.Context, t *browseTarget) (*ChildrenView, error) {
	var view ChildrenView
	err := h.withRuns(ctx, t, func(idx, before *indexread.Index) error {
		t.resolvePrefix(idx)
		pos, ok := idx.Lookup(t.prefix)
		if !ok {
			return inventory.ErrNotFound
		}
		var err error
		view, err = h.children(idx, before, pos, t)

		return err
	})
	if err != nil {
		return nil, err
	}

	return &view, nil
}

// children reads one page of the children at pos, beside what each held
// before.
func (h *Handlers) children(idx, before *indexread.Index, pos uint64, t *browseTarget) (ChildrenView, error) {
	view := ChildrenView{Since: before != nil, HasCost: !idx.NoStorageClass()}
	h.settleSort(t, idx, before)
	level := idx.Stats(pos).TotalBytes
	var total int
	var page BrowsePagination
	var err error
	if t.sortBy == inventory.SortColSizeChange || t.sortBy == inventory.SortColCostChange {
		total, page, err = h.childrenByChange(&view, idx, before, level, t)
	} else {
		total, page, err = h.childrenByValue(&view, idx, before, pos, t)
	}
	if err != nil {
		return ChildrenView{}, err
	}
	q := t.levelQuery(h.base)
	q.target = "#" + childrenTarget
	view.Nav = buildLevelNav(q, t.rootLabel(), inventory.SortLinks(t.sortBy, t.dir), page)
	view.Count = "none"
	if total > 0 {
		view.Count = "all " + humanfmt.Grouped(uint64(total))
	}
	if page.Pages > 1 {
		view.Count = humanfmt.Grouped(uint64(page.FirstRow)) + "–" + humanfmt.Grouped(uint64(page.LastRow)) + " of " + humanfmt.Grouped(uint64(total))
	}
	view.markBig()

	return view, nil
}

// settleSort replaces a sort the two runs can't answer with the default.
func (h *Handlers) settleSort(t *browseTarget, idx, before *indexread.Index) {
	noCost := idx.NoStorageClass()
	switch t.sortBy {
	case inventory.SortColCost:
		if !noCost {
			return
		}
	case inventory.SortColCostChange:
		if before != nil && !noCost && !before.NoStorageClass() {
			return
		}
	case inventory.SortColSizeChange:
		if before != nil {
			return
		}
	default:
		return
	}
	t.sortBy, t.dir = inventory.SortColSize, inventory.SortDirDesc
}

// markBig fills the cells of the page's largest changes.
func (v *ChildrenView) markBig() {
	var cost, size []*templates.Change
	for i := range v.Rows {
		if c := v.Rows[i].Change; c != nil {
			cost, size = append(cost, &c.Cost), append(size, &c.Size)
		}
	}
	markBig(cost)
	markBig(size)
}

// absentFigures is what a run holds at a prefix it lacks.
func absentFigures(idx *indexread.Index) RunFigures {
	return RunFigures{CostKnown: true, NoClasses: idx.NoStorageClass()}
}

// childrenByValue adds the page of children ordered by what they hold
// now, each looked up in the run before.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (h *Handlers) childrenByValue(view *ChildrenView, idx, before *indexread.Index, pos uint64, t *browseTarget) (int, BrowsePagination, error) {
	var cost inventory.CostFunc
	var buf []indexread.TierBreakdown
	if view.HasCost {
		cost = func(p uint64) uint64 {
			buf = idx.AppendTierBreakdown(buf[:0], p)

			return h.prices.MonthlyTotal(buf)
		}
	}
	page, err := h.levels.PageChildren(idx, pos, inventory.ChildQuery{SortBy: t.sortBy, Dir: t.dir, Page: t.page, PageSize: t.pageSize}, cost)
	if err != nil {
		return 0, BrowsePagination{}, fmt.Errorf("browse children: %w", err)
	}
	level := idx.Stats(pos).TotalBytes
	if page.Total < inventory.LevelCacheMinChildren {
		row, err := h.directRow(idx, before, pos, t.prefix)
		if err != nil {
			return 0, BrowsePagination{}, err
		}
		view.addDirect(row, level)
	} else {
		view.DirectURL = h.directURL(t)
	}
	at := func(idx *indexread.Index, p uint64) RunFigures {
		buf = idx.AppendTierBreakdown(buf[:0], p)

		return h.figuresOf(idx, idx.Stats(p), buf)
	}
	for _, p := range page.Positions {
		prefix, segment := idx.ChildPrefix(t.prefix, p)
		row := newChildRow(at(idx, p))
		row.Name = childName(segment + "/")
		if idx.HasChildren(p) {
			row.Href = h.base.BrowseLink(t.link, prefix)
		}
		row.ShareH, _ = shareOf(row.Figures.Bytes, level)
		if before != nil {
			was := absentFigures(before)
			if q, ok := before.Lookup(prefix); ok {
				was = at(before, q)
			} else {
				row.Tag = tagNew
			}
			row.Change = new(changeSince(&was, &row.Figures))
		}
		view.Rows = append(view.Rows, row)
	}

	return page.Total, page.Pagination, nil
}

// childrenByChange adds the page of children of either run ordered by how
// they changed. It reads every child of both.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (h *Handlers) childrenByChange(view *ChildrenView, idx, before *indexread.Index, level uint64, t *browseTarget) (int, BrowsePagination, error) {
	sortBy := inventory.SortColSize
	if t.sortBy == inventory.SortColCostChange {
		sortBy = inventory.SortColCost
	}
	data, err := h.levels.CompareLevel(before, idx, t.prefix, inventory.CompareQuery{SortBy: sortBy, Dir: t.dir, Page: t.page, PageSize: t.pageSize}, h.compareCost())
	if err != nil {
		return 0, BrowsePagination{}, fmt.Errorf("children by change: %w", err)
	}
	was, is := h.figuresOf(before, data.DirectA.Stats, data.DirectA.Tiers), h.figuresOf(idx, data.DirectB.Stats, data.DirectB.Tiers)
	view.addDirect(newDirectRow(&was, &is), level)
	for i := range data.Children {
		c := &data.Children[i]
		was, is := absentFigures(before), absentFigures(idx)
		if c.Status != inventory.CompareAdded {
			was.Objects, was.Bytes, was.CostMicro, was.CostKnown = c.Objects.Before, c.Bytes.Before, c.CostBefore, c.PricedA
		}
		if c.Status != inventory.CompareRemoved {
			is.Objects, is.Bytes, is.CostMicro, is.CostKnown = c.Objects.After, c.Bytes.After, c.CostAfter, c.PricedB
		}
		row := newChildRow(is)
		row.Name, row.Change = childName(c.Segment+"/"), new(changeSince(&was, &is))
		row.ShareH, _ = shareOf(row.Figures.Bytes, level)
		switch c.Status {
		case inventory.CompareAdded:
			row.Tag = tagNew
		case inventory.CompareRemoved:
			row.Tag, row.Gone = tagGone, true
		default:
		}
		if pos, ok := idx.Lookup(c.Prefix); ok && idx.HasChildren(pos) {
			row.Href = h.base.BrowseLink(t.link, c.Prefix)
		}
		view.Rows = append(view.Rows, row)
	}

	return data.Total, data.Pagination, nil
}

// addDirect puts the row of the objects directly at the level first; nil
// when there are none.
func (v *ChildrenView) addDirect(row *ChildRow, level uint64) {
	if row == nil {
		return
	}
	row.ShareH, _ = shareOf(row.Figures.Bytes, level)
	v.Rows = append([]ChildRow{*row}, v.Rows...)
}

// newDirectRow is the row of the objects directly at a level, nil when
// neither run has any. Was is nil without a run before.
func newDirectRow(was, is *RunFigures) *ChildRow {
	if is.Objects == 0 && (was == nil || was.Objects == 0) {
		return nil
	}
	row := new(newChildRow(*is))
	row.Direct = true
	if was != nil {
		row.Change = new(changeSince(was, is))
	}

	return row
}

// directRow reads the objects directly at the level: every child, once
// for a large level.
func (h *Handlers) directRow(idx, before *indexread.Index, pos uint64, prefix string) (*ChildRow, error) {
	read := func(idx *indexread.Index, pos uint64) (*RunFigures, error) {
		d, err := h.levels.DirectObjects(idx, pos)
		if err != nil {
			return nil, fmt.Errorf("direct objects: %w", err)
		}

		return new(h.figuresOf(idx, d.Stats, d.Tiers)), nil
	}
	is, err := read(idx, pos)
	if err != nil {
		return nil, err
	}
	if before == nil {
		return newDirectRow(nil, is), nil
	}
	was := new(absentFigures(before))
	if p, ok := before.Lookup(prefix); ok {
		if was, err = read(before, p); err != nil {
			return nil, err
		}
	}

	return newDirectRow(was, is), nil
}

func (h *Handlers) directURL(t *browseTarget) string {
	q := url.Values{paramInventory: {t.link.Inventory}, paramRun: {t.run.Run}, paramSince: {sinceNone}, "prefix": {t.prefix}}
	if t.since != nil {
		q.Set(paramSince, t.since.Run)
	}

	return h.base.Path("/partials/browse/direct?") + q.Encode()
}

// BrowseDirectPartial renders the row of the objects directly at a large
// level, which its page asks for on its own; nothing when there are none.
func (h *Handlers) BrowseDirectPartial(w http.ResponseWriter, r *http.Request) {
	t := resolveBrowse(r.URL.Query(), h.loadedInventories())
	if t.run == nil {
		http.Error(w, "This run is no longer loaded.", http.StatusConflict)

		return
	}
	var view ChildrenView
	err := h.withRuns(r.Context(), &t, func(idx, before *indexread.Index) error {
		view.Since, view.HasCost = before != nil, !idx.NoStorageClass()
		pos, ok := idx.Lookup(t.prefix)
		if !ok {
			return nil
		}
		row, err := h.directRow(idx, before, pos, t.prefix)
		view.addDirect(row, idx.Stats(pos).TotalBytes)

		return err
	})
	if err != nil {
		h.browseError(w, r, t.inventoryID, err)

		return
	}
	h.renderHTMLPartial(w, r, "browse_rows.html", "failed to render direct objects", view)
}
