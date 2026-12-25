package inventory

import (
	"slices"
	"strconv"
	"strings"
)

// Browse-view types and helpers. These describe a single level of the
// prefix trie as rendered by the explorer. They are pure domain values
// (no HTTP, no JSON tags) so the HTTP layer can compose them into its
// response shape and the domain stays test-independent of the renderer.

// Sort column / direction identifiers used in URLs and templates.
const (
	SortColSegment = "segment"
	SortColObjects = "objects"
	SortColSize    = "size"
	SortColCost    = "cost"
	// SortColSizeChange and SortColCostChange order by the change since
	// another run; Browse's page only.
	SortColSizeChange = "size_change"
	SortColCostChange = "cost_change"

	SortDirAsc  = "asc"
	SortDirDesc = "desc"

	DefaultPageSize = 100
	MaxPageSize     = 500
)

// Sort-indicator glyphs rendered next to the active column header.
// Templates pipe these through as-is so direction is visually obvious.
const (
	sortIndicatorAsc  = "↑"
	sortIndicatorDesc = "↓"
)

// BrowseCrumb is one segment of the breadcrumb trail.
type BrowseCrumb struct {
	Label  string
	Prefix string
}

// BrowseChild is one immediate-child prefix shown in the explorer.
type BrowseChild struct {
	Segment                 string
	Prefix                  string
	ObjectCount             uint64
	TotalBytes              uint64
	MonthlyCostMicrodollars uint64
	HasChildren             bool
	// Priced is set when the row holds a storage class with a price.
	Priced bool
}

// BrowseSortLink carries the {sort, dir, indicator} bundle a column
// header click should send and display.
type BrowseSortLink struct {
	Sort      string
	Dir       string
	Indicator string
}

// BrowsePagination describes the slice of children rendered for one page.
type BrowsePagination struct {
	Page     int
	PageSize int
	Pages    int
	FirstRow int
	LastRow  int
	PrevPage int
	NextPage int
}

// PageParams is the (page, size) pair produced by NormalizePage.
type PageParams struct {
	Page int
	Size int
}

// NormalizePage clamps page (≥1) and size (1..MaxPageSize) from user
// input.
func NormalizePage(pageStr, sizeStr string) PageParams {
	page := 1
	if v, err := strconv.Atoi(pageStr); err == nil && v >= 1 {
		page = v
	}
	size := DefaultPageSize
	if v, err := strconv.Atoi(sizeStr); err == nil && v >= 1 {
		size = v
	}
	if size > MaxPageSize {
		size = MaxPageSize
	}

	return PageParams{Page: page, Size: size}
}

// SortParams is the (column, direction) pair produced by NormalizeSort
// and NormalizeCompareSort.
type SortParams struct {
	Col string
	Dir string
}

// NormalizeSort clamps sort/dir from user input to known values. A
// missing or unknown column sorts by size, so a level opens on where
// its space is. A missing or unknown direction is asc for segment and
// desc for the numeric columns.
func NormalizeSort(sortBy, dir string) SortParams {
	return normalizeSortParams(sortBy, dir,
		SortColSize,
		[]string{SortColObjects, SortColSize, SortColCost, SortColSegment},
		[]string{SortColSegment},
	)
}

// NormalizePageSort is NormalizeSort for Browse's page, which sorts by
// change too.
func NormalizePageSort(sortBy, dir string) SortParams {
	return normalizeSortParams(sortBy, dir,
		SortColSize,
		[]string{SortColObjects, SortColSize, SortColCost, SortColSegment, SortColSizeChange, SortColCostChange},
		[]string{SortColSegment},
	)
}

// normalizeSortParams is the shared helper behind NormalizeSort and
// NormalizeCompareSort. DefaultCol is returned when sortBy doesn't
// match anything in allowed; ascCols lists columns whose default
// direction is ascending (everything else defaults to descending).
func normalizeSortParams(sortBy, dir, defaultCol string, allowed, ascCols []string) SortParams {
	col := defaultCol
	if slices.Contains(allowed, sortBy) {
		col = sortBy
	}
	if dir == SortDirAsc || dir == SortDirDesc {
		return SortParams{Col: col, Dir: dir}
	}
	direction := SortDirDesc
	if slices.Contains(ascCols, col) {
		direction = SortDirAsc
	}

	return SortParams{Col: col, Dir: direction}
}

// Paginate returns the 1-indexed window for page of total items at pageSize.
func Paginate(total, page, pageSize int) BrowsePagination {
	if total == 0 || pageSize <= 0 {
		return BrowsePagination{Page: 1, PageSize: pageSize}
	}
	pages := (total + pageSize - 1) / pageSize
	if page > pages {
		page = pages
	}
	if page < 1 {
		page = 1
	}
	first := (page-1)*pageSize + 1
	last := min(first+pageSize-1, total)
	p := BrowsePagination{
		Page:     page,
		PageSize: pageSize,
		Pages:    pages,
		FirstRow: first,
		LastRow:  last,
	}
	if page > 1 {
		p.PrevPage = page - 1
	}
	if page < pages {
		p.NextPage = page + 1
	}

	return p
}

// SortLinks builds the per-column {sort, dir, indicator} bundle for the
// column headers. The active column toggles direction on click; other
// columns get their default (asc for segment, desc for numerics).
func SortLinks(currentSort, currentDir string) map[string]BrowseSortLink {
	cols := []struct {
		key        string
		defaultDir string
	}{
		{SortColSegment, SortDirAsc},
		{SortColObjects, SortDirDesc},
		{SortColSize, SortDirDesc},
		{SortColCost, SortDirDesc},
		{SortColSizeChange, SortDirDesc},
		{SortColCostChange, SortDirDesc},
	}
	links := make(map[string]BrowseSortLink, len(cols))
	for _, c := range cols {
		link := BrowseSortLink{Sort: c.key, Dir: c.defaultDir}
		if c.key == currentSort {
			if currentDir == SortDirAsc {
				link.Dir = SortDirDesc
				link.Indicator = sortIndicatorAsc
			} else {
				link.Dir = SortDirAsc
				link.Indicator = sortIndicatorDesc
			}
		}
		links[c.key] = link
	}

	return links
}

// Breadcrumbs returns Root + one Crumb per slash-separated segment.
func Breadcrumbs(prefix string) []BrowseCrumb {
	crumbs := []BrowseCrumb{{Label: "Root", Prefix: ""}}
	if prefix == "" {
		return crumbs
	}
	trimmed := strings.TrimSuffix(prefix, "/")
	parts := strings.Split(trimmed, "/")
	var cum strings.Builder
	for _, p := range parts {
		cum.WriteString(p + "/")
		crumbs = append(crumbs, BrowseCrumb{Label: p, Prefix: cum.String()})
	}

	return crumbs
}

// ResolvePrefix returns the prefix meant by what someone typed: as it
// is, with the trailing slash it lacks, or without the s3:// URL of
// bucket, the inventoried one, in front. The first form that exists
// wins; when none does, the last is returned.
func ResolvePrefix(typed, bucket string, exists func(prefix string) bool) string {
	forms := []string{typed}
	if path, ok := strings.CutPrefix(typed, "s3://"+bucket); ok && bucket != "" && (path == "" || path[0] == '/') {
		forms = append(forms, strings.TrimPrefix(path, "/"))
	}
	for _, f := range forms {
		if exists(f) {
			return f
		}
		if !strings.HasSuffix(f, "/") && exists(f+"/") {
			return f + "/"
		}
	}

	return forms[len(forms)-1]
}
