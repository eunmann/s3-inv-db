package handlers

import (
	"fmt"
	"html/template"
	"maps"
	"net/url"
	"strconv"
	"strings"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
)

// LevelNav is the navigation around one Browse or Compare level, which
// partials/level_nav.html renders: the breadcrumb trail, the sortable
// column headers and the pager. Every link's URL is both its href, so
// it works without htmx and opens in a new tab, and its hx-get.
type LevelNav struct {
	Sort    map[string]NavSort
	Form    LevelForm
	Target  string
	PrevURL string
	NextURL string
	// Announce says which level is shown and in what order, for the
	// status region screen readers read after a swap.
	Announce string
	Crumbs   []NavCrumb
	Page     int
	Pages    int
}

// PagerView is the pager above or below a level's table.
type PagerView struct {
	Place string
	Nav   LevelNav
}

// Pager is the nav's pager at place, "top" or "bottom".
func (n LevelNav) Pager(place string) PagerView { return PagerView{Place: place, Nav: n} }

// LevelForm is what the page's form keeps of the level shown: the text
// of its prefix box and, as hidden inputs of the form ID names, the
// view's other parameters. It is rendered inside the level, so a swap
// replaces it.
type LevelForm struct {
	ID     string
	Prefix string
	Fields []FormField
}

// FormField is one hidden input.
type FormField struct {
	Name, Value string
}

// NavCrumb is one breadcrumb; the last is the level shown.
type NavCrumb struct {
	Label   template.HTML
	URL     string
	Current bool
}

// NavSort is one sortable column header. Target is the element the
// level swaps into, repeated here because a template "define" takes
// one value.
type NavSort struct {
	ID        string
	Label     string
	URL       string
	Indicator string
	AriaSort  string
	Target    string
}

// levelQuery is the query string of one level view: the params every
// link of the level keeps (the run or runs, the filter, the page size)
// and the prefix, order and page each link sets.
type levelQuery struct {
	keep   url.Values
	path   string
	target string
	form   string
	prefix string
	sortBy string
	dir    string
	// defaultSort is the sort a request without one gets.
	defaultSort string
	pageSize    int
}

// levelForm is the page form's share of the view. A prefix a text box
// can't hold (it drops line breaks and invalid UTF-8) is escaped, and
// the form says so, so that submitting it asks for the same prefix.
func (q levelQuery) levelForm() LevelForm {
	f := LevelForm{ID: q.form}
	add := func(name, value string) {
		if value != "" {
			f.Fields = append(f.Fields, FormField{Name: name, Value: value})
		}
	}
	var escaped bool
	if f.Prefix, escaped = humanfmt.EscapeKey(q.prefix); escaped {
		add(paramEscaped, trueLiteral)
	}
	if q.sortBy != q.defaultSort || q.dir != inventory.SortDirDesc {
		add("sort", q.sortBy)
		add("dir", q.dir)
	}
	add("page_size", pageSizeParam(q.pageSize))
	add(paramShowUnchanged, q.keep.Get(paramShowUnchanged))

	return f
}

func (q levelQuery) url(prefix, sortBy, dir string, page int) string {
	v := maps.Clone(q.keep)
	set := func(k, val string) {
		if val != "" {
			v.Set(k, val)
		}
	}
	set("prefix", prefix)
	set("sort", sortBy)
	set("dir", dir)
	if page > 1 {
		v.Set("page", strconv.Itoa(page))
	}
	set("page_size", pageSizeParam(q.pageSize))

	return q.path + "?" + v.Encode()
}

// pageSizeParam is the page_size every link of a level carries: none
// for the default.
func pageSizeParam(size int) string {
	if size == inventory.DefaultPageSize {
		return ""
	}

	return strconv.Itoa(size)
}

// buildLevelNav builds a level's links. Breadcrumbs open their level in
// its default order; sort headers keep the prefix and start at page 1;
// the pager keeps the order. The root crumb is labelled rootLabel.
func buildLevelNav(q levelQuery, rootLabel string, sortLinks map[string]inventory.BrowseSortLink, p inventory.BrowsePagination) LevelNav {
	nav := LevelNav{Target: q.target, Page: p.Page, Pages: p.Pages}
	nav.Form = q.levelForm()
	crumbs := inventory.Breadcrumbs(q.prefix)
	nav.Crumbs = make([]NavCrumb, len(crumbs))
	for i, c := range crumbs {
		nav.Crumbs[i] = NavCrumb{Label: templates.KeyHTML(c.Label + "/"), URL: q.url(c.Prefix, "", "", 1), Current: i == len(crumbs)-1}
	}
	nav.Crumbs[0].Label = templates.KeyHTML(rootLabel)
	name, _ := humanfmt.EscapeKey(q.prefix)
	if name == "" {
		name = rootLabel
	}
	nav.Announce = "Showing " + name
	if link, ok := sortLinks[q.sortBy]; ok && link.Indicator != "" {
		order := "descending"
		if q.dir == inventory.SortDirAsc {
			order = "ascending"
		}
		nav.Announce += ", sorted by " + strings.ToLower(sortLabel(q.sortBy)) + ", " + order
	}
	if p.Pages > 1 {
		nav.Announce += fmt.Sprintf(", page %d of %d", p.Page, p.Pages)
	}
	nav.Sort = make(map[string]NavSort, len(sortLinks))
	for col, link := range sortLinks {
		s := NavSort{ID: "sort-" + col, Label: sortLabel(col), URL: q.url(q.prefix, link.Sort, link.Dir, 1), Indicator: link.Indicator, Target: q.target}
		if col == q.sortBy {
			s.AriaSort = "descending"
			if q.dir == inventory.SortDirAsc {
				s.AriaSort = "ascending"
			}
		}
		nav.Sort[col] = s
	}
	if p.PrevPage > 0 {
		nav.PrevURL = q.url(q.prefix, q.sortBy, q.dir, p.PrevPage)
	}
	if p.NextPage > 0 {
		nav.NextURL = q.url(q.prefix, q.sortBy, q.dir, p.NextPage)
	}

	return nav
}

// sortLabel is a children table column's header.
func sortLabel(col string) string {
	switch col {
	case inventory.SortColCompareStatus:
		return "Status"
	case inventory.SortColSegment:
		return "Name"
	case inventory.SortColSize:
		return "Size"
	case inventory.SortColObjects:
		return "Objects"
	case inventory.SortColCost:
		return "Est. $/mo"
	case inventory.SortColSizeChange, inventory.SortColCostChange:
		return "Change"
	}

	return col
}

// rootLabel names a run's root prefix: its source bucket's address, or
// "/" for an ID that doesn't name one.
func rootLabel(id inventory.ID) string {
	if p := id.Split(); p.OK {
		return "s3://" + p.Source + "/"
	}

	return "/"
}
