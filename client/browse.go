package client

import (
	"context"
	"net/http"
	"net/url"
	"time"
)

// BrowseQuery selects one page of a prefix's children in one run. Sort
// is "size" (the default), "objects", "cost" or "segment"; Dir is "asc"
// or "desc" (the default for all but segment). A zero Page or PageSize
// takes the server's default: page 1 of 100 (at most 500).
type BrowseQuery struct {
	InventoryID string
	Prefix      string
	Sort        string
	Dir         string
	// CompareWith is another loaded run of the same configuration whose
	// numbers are given beside this one's.
	CompareWith string
	Page        int
	PageSize    int
	// Direct asks for the objects in none of the prefix's children, which
	// reads every child.
	Direct bool
}

func (q BrowseQuery) values() url.Values {
	v := url.Values{queryInventoryID: {q.InventoryID}, queryPrefix: {q.Prefix}}
	setSortAndPage(v, q.Sort, q.Dir, q.Page, q.PageSize)
	if q.Direct {
		v.Set("direct", "true")
	}
	if q.CompareWith != "" {
		v.Set("compare_with", q.CompareWith)
	}

	return v
}

// BrowseResponse is a prefix in one run and one page of its children.
type BrowseResponse struct {
	Stats BrowseStats `json:"stats"`
	// Direct is set when BrowseQuery.Direct is; with every child the
	// objects add up to Stats.
	Direct        *Amount       `json:"direct,omitempty"`
	InventoryID   string        `json:"inventory_id"`
	Prefix        string        `json:"prefix"`
	Sort          string        `json:"sort"`
	Dir           string        `json:"dir"`
	Breadcrumbs   []Breadcrumb  `json:"breadcrumbs"`
	Children      []BrowseChild `json:"children"`
	Pagination    Pagination    `json:"pagination"`
	TotalChildren int           `json:"total_children"`
	// NotFound is set when the run has no such prefix.
	NotFound bool `json:"not_found,omitempty"`
	// Matches are the first prefixes, at most 50, that a missing one may
	// be the start of.
	Matches []string `json:"matches,omitempty"`
	// Coverage is what the run's inventory covers.
	Coverage *Coverage `json:"coverage,omitempty"`
	// Before is the run asked for in CompareWith.
	Before *BrowseBefore `json:"before,omitempty"`
}

// BrowseBefore is the browsed prefix in the run it is compared with. The
// children are only those of the browsed run: Changes and Compare list
// what is gone.
type BrowseBefore struct {
	InventoryID string `json:"inventory_id"`
	// Prefix is nil when that run has no such prefix.
	Prefix *Amount `json:"prefix,omitempty"`
	// Direct is set when BrowseQuery.Direct is and that run has the prefix.
	Direct *Amount `json:"direct,omitempty"`
	// Coverage is what that run's inventory covers.
	Coverage *Coverage `json:"coverage,omitempty"`
	// UnpricedTiers is CostEstimate's for this run: its costs leave them
	// out.
	UnpricedTiers []string `json:"unpriced_tiers,omitempty"`
	// NoStorageClass is as in BrowseStats.
	NoStorageClass bool `json:"no_storage_class,omitempty"`
}

// Coverage is what a run's inventory covers. No inventory covers
// incomplete multipart uploads, requests or data transfer.
type Coverage struct {
	// ScannedAt is when S3 made the inventory; zero when it doesn't say.
	ScannedAt time.Time `json:"scanned_at,omitzero"`
	// AllVersions says noncurrent versions are counted, not only current
	// objects.
	AllVersions bool `json:"all_versions"`
	// MissingColumns are the inventory fields the numbers would use and
	// the inventory lacks: "StorageClass", "IntelligentTieringAccessTier",
	// and "IsLatest" when it lists all versions.
	MissingColumns []string `json:"missing_columns,omitempty"`
}

// Amount is some objects, their bytes and what storing them costs a
// month, in microdollars; the cost is 0 when unknown.
type Amount struct {
	ObjectCount             uint64 `json:"object_count"`
	TotalBytes              uint64 `json:"total_bytes"`
	MonthlyCostMicrodollars uint64 `json:"monthly_cost_microdollars,omitempty"`
}

// Breadcrumb is one step of the path from the root to a prefix.
type Breadcrumb struct {
	Label  string `json:"label"`
	Prefix string `json:"prefix"`
}

// BrowseStats is the browsed prefix's totals.
type BrowseStats struct {
	CostEstimate  *CostEstimate `json:"cost_estimate,omitempty"`
	TierBreakdown []TierStats   `json:"tier_breakdown,omitempty"`
	ObjectCount   uint64        `json:"object_count"`
	TotalBytes    uint64        `json:"total_bytes"`
	HasTierData   bool          `json:"has_tier_data"`
	// NoStorageClass is set when the inventory has no StorageClass
	// column: its storage classes and costs are unknown.
	NoStorageClass bool `json:"no_storage_class,omitempty"`
	// Noncurrent is the noncurrent versions among the objects; nil when
	// the inventory doesn't say which they are.
	Noncurrent *Amount `json:"noncurrent,omitempty"`
}

// BrowseChild is one child prefix.
type BrowseChild struct {
	Segment                 string `json:"segment"`
	Prefix                  string `json:"prefix"`
	ObjectCount             uint64 `json:"object_count"`
	TotalBytes              uint64 `json:"total_bytes"`
	MonthlyCostMicrodollars uint64 `json:"monthly_cost_microdollars,omitempty"`
	HasChildren             bool   `json:"has_children"`
	// Before is the child in the run of CompareWith, nil when that run
	// lacks it.
	Before *Amount `json:"before,omitempty"`
}

// Pagination is the page shown of Total children.
type Pagination struct {
	Page     int `json:"page"`
	PageSize int `json:"page_size"`
	Pages    int `json:"pages"`
	Total    int `json:"total"`
}

// CompareQuery selects one page of a prefix's children compared
// between two runs of one configuration: From the baseline, To the run
// compared with it. Sort is "status", "segment", "objects", "size" or
// "cost", empty for the server's default order. Unchanged children are
// left out unless ShowUnchanged. Page and PageSize are as BrowseQuery's.
type CompareQuery struct {
	From          string
	To            string
	Prefix        string
	Sort          string
	Dir           string
	Page          int
	PageSize      int
	ShowUnchanged bool
}

func (q CompareQuery) values() url.Values {
	v := url.Values{"from": {q.From}, "to": {q.To}, queryPrefix: {q.Prefix}}
	setSortAndPage(v, q.Sort, q.Dir, q.Page, q.PageSize)
	if q.ShowUnchanged {
		v.Set("show_unchanged", "true")
	}

	return v
}

// CompareStatus is how a child changed between the two runs.
type CompareStatus string

// Compare statuses.
const (
	CompareAdded     CompareStatus = "added"
	CompareRemoved   CompareStatus = "removed"
	CompareChanged   CompareStatus = "changed"
	CompareUnchanged CompareStatus = "unchanged"
)

// CompareResponse is a prefix compared between two runs, and one page
// of its children. Costs are monthly storage in microdollars, set when
// HasCost; the API costs are the one-time PUT requests to write each
// side's objects.
type CompareResponse struct {
	Sort        string         `json:"sort"`
	To          string         `json:"to"`
	Prefix      string         `json:"prefix"`
	From        string         `json:"from"`
	Dir         string         `json:"dir"`
	Breadcrumbs []Breadcrumb   `json:"breadcrumbs"`
	Children    []CompareChild `json:"children"`
	Self        CompareSelf    `json:"self"`
	// DirectFrom and DirectTo are each side's objects directly at the
	// prefix.
	DirectFrom    Amount              `json:"direct_from"`
	DirectTo      Amount              `json:"direct_to"`
	StatusCounts  CompareStatusCounts `json:"status_counts"`
	Pagination    Pagination          `json:"pagination"`
	TotalChildren int                 `json:"total_children"`
	HideUnchanged bool                `json:"hide_unchanged"`
	// NotFound is set when neither run has the prefix.
	NotFound bool `json:"not_found,omitempty"`
	// NoStorageClassFrom and NoStorageClassTo are set for a run whose
	// inventory has no StorageClass column. With either set no costs are
	// compared.
	NoStorageClassFrom bool `json:"no_storage_class_from,omitempty"`
	NoStorageClassTo   bool `json:"no_storage_class_to,omitempty"`
	// UnpricedTiers are the prefix's tiers in either run that the server's
	// price table has no price for: costs leave them out.
	UnpricedTiers []string `json:"unpriced_tiers,omitempty"`
}

// CompareSelf is the compared prefix's totals, before (From) and after
// (To).
type CompareSelf struct {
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

// CompareChild is one child prefix compared.
type CompareChild struct {
	Segment                   string        `json:"segment"`
	Prefix                    string        `json:"prefix"`
	Status                    CompareStatus `json:"status"`
	BytesAfter                uint64        `json:"bytes_after"`
	CostDeltaMicrodollars     int64         `json:"cost_delta_microdollars,omitempty"`
	ObjectsAfter              uint64        `json:"objects_after"`
	ObjectsDelta              int64         `json:"objects_delta"`
	BytesBefore               uint64        `json:"bytes_before"`
	APICostDeltaMicrodollars  int64         `json:"api_cost_delta_microdollars"`
	BytesDelta                int64         `json:"bytes_delta"`
	APICostAfterMicrodollars  uint64        `json:"api_cost_after_microdollars"`
	CostBeforeMicrodollars    uint64        `json:"cost_before_microdollars,omitempty"`
	CostAfterMicrodollars     uint64        `json:"cost_after_microdollars,omitempty"`
	ObjectsBefore             uint64        `json:"objects_before"`
	APICostBeforeMicrodollars uint64        `json:"api_cost_before_microdollars"`
	HasCost                   bool          `json:"has_cost"`
	HasChildren               bool          `json:"has_children"`
}

// CompareStatusCounts counts the prefix's children by status, across
// every page.
type CompareStatusCounts struct {
	Added     int `json:"added"`
	Removed   int `json:"removed"`
	Changed   int `json:"changed"`
	Unchanged int `json:"unchanged"`
}

// Browse returns a prefix in one run and a page of its children: GET
// /api/browse.
func (c *Client) Browse(ctx context.Context, q BrowseQuery) (BrowseResponse, error) {
	var out BrowseResponse
	err := c.do(ctx, request{method: http.MethodGet, path: "/api/browse", query: q.values(), out: &out})

	return out, err
}

// Compare compares a prefix between two runs: GET /api/compare.
func (c *Client) Compare(ctx context.Context, q CompareQuery) (CompareResponse, error) {
	var out CompareResponse
	err := c.do(ctx, request{method: http.MethodGet, path: "/api/compare", query: q.values(), out: &out})

	return out, err
}

func setSortAndPage(v url.Values, sort, dir string, page, pageSize int) {
	if sort != "" {
		v.Set("sort", sort)
	}
	if dir != "" {
		v.Set("dir", dir)
	}
	setInt(v, "page", page)
	setInt(v, "page_size", pageSize)
}
