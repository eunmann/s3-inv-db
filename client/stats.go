package client

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
)

// Query parameters more than one route takes.
const (
	queryPrefix      = "prefix"
	queryInventoryID = "inventory_id"
)

// StatsQuery selects one prefix's stats. An empty Prefix is the root.
type StatsQuery struct {
	Prefix string
	// ShowTiers adds the per-storage-class breakdown.
	ShowTiers bool
	// EstimateCost adds the monthly storage cost estimate.
	EstimateCost bool
}

func (q StatsQuery) values() url.Values {
	v := url.Values{queryPrefix: {q.Prefix}}
	if q.ShowTiers {
		v.Set("show_tiers", "true")
	}
	if q.EstimateCost {
		v.Set("estimate_cost", "true")
	}

	return v
}

// StatsResponse is one prefix's stats. The *Human fields are the
// numbers formatted for people ("1.2K", "3.00 GiB").
type StatsResponse struct {
	CostEstimate     *CostEstimate `json:"cost_estimate,omitempty"`
	Prefix           string        `json:"prefix"`
	ObjectCountHuman string        `json:"object_count_human"`
	TotalBytesHuman  string        `json:"total_bytes_human"`
	TierBreakdown    []TierStats   `json:"tier_breakdown,omitempty"`
	ObjectCount      uint64        `json:"object_count"`
	TotalBytes       uint64        `json:"total_bytes"`
	// NoStorageClass is set when tiers or a cost were asked for but the
	// inventory has no StorageClass column, so neither is known.
	NoStorageClass bool `json:"no_storage_class,omitempty"`
	// Noncurrent is the noncurrent versions among the objects; nil when
	// the inventory doesn't say which they are.
	Noncurrent *Amount `json:"noncurrent,omitempty"`
}

// TierStats is one storage class's share of a prefix.
type TierStats struct {
	// TierName is the S3 storage class, or "INTELLIGENT_TIERING_<tier>"
	// for an Intelligent-Tiering access tier. Objects under 128 KiB of a
	// class that bills them differently are under its name plus "_SMALL".
	TierName         string `json:"tier_name"`
	ObjectCountHuman string `json:"object_count_human"`
	BytesHuman       string `json:"bytes_human"`
	ObjectCount      uint64 `json:"object_count"`
	Bytes            uint64 `json:"bytes"`
	// NoncurrentObjectCount and NoncurrentBytes are the noncurrent
	// versions among them, when the inventory says which they are.
	NoncurrentObjectCount uint64 `json:"noncurrent_object_count,omitempty"`
	NoncurrentBytes       uint64 `json:"noncurrent_bytes,omitempty"`
}

// CostEstimate is a prefix's estimated monthly storage cost, in
// microdollars (millionths of a US dollar), with formatted totals.
type CostEstimate struct {
	// PriceTable names the server's price table; empty when its file has
	// no name.
	PriceTable string `json:"price_table,omitempty"`
	// PerTierMicrodollars and PerTierFormatted are keyed by tier name;
	// set when the query asked for tiers too. The tiers' costs sum to
	// the total: the surcharges below are part of them.
	PerTierMicrodollars map[string]uint64 `json:"per_tier_microdollars,omitempty"`
	PerTierFormatted    map[string]string `json:"per_tier_formatted,omitempty"`
	// UnpricedTiers are the tiers with objects that the server's price
	// table has no price for; the total leaves them out.
	UnpricedTiers               []string `json:"unpriced_tiers,omitempty"`
	TotalFormatted              string   `json:"total_formatted"`
	TotalMicrodollars           uint64   `json:"total_microdollars"`
	MonitoringMicrodollars      uint64   `json:"monitoring_microdollars,omitempty"`
	MinObjectSizeMicrodollars   uint64   `json:"min_object_size_microdollars,omitempty"`
	GlacierOverheadMicrodollars uint64   `json:"glacier_overhead_microdollars,omitempty"`
}

// DescendantsQuery selects one page of a prefix's descendants at a
// depth below it. A zero field takes the server's default: depth 1,
// limit 1000 (at most 10000), offset 0, no minimum.
type DescendantsQuery struct {
	Prefix   string
	Depth    int
	Limit    int
	Offset   int
	MinCount uint64
	MinBytes uint64
}

func (q DescendantsQuery) values() url.Values {
	v := url.Values{queryPrefix: {q.Prefix}}
	setInt(v, "depth", q.Depth)
	setInt(v, "limit", q.Limit)
	setInt(v, "offset", q.Offset)
	setFilter(v, q.MinCount, q.MinBytes)

	return v
}

// Descendant is one descendant prefix.
type Descendant struct {
	Prefix           string `json:"prefix"`
	ObjectCountHuman string `json:"object_count_human"`
	TotalBytesHuman  string `json:"total_bytes_human"`
	ObjectCount      uint64 `json:"object_count"`
	TotalBytes       uint64 `json:"total_bytes"`
	Depth            uint32 `json:"depth"`
}

// DescendantsResponse is one page of descendants. Total counts every
// match; Limit and Offset are the values the server applied.
type DescendantsResponse struct {
	Descendants []Descendant `json:"descendants"`
	Total       int          `json:"total"`
	Limit       int          `json:"limit"`
	Offset      int          `json:"offset"`
}

// TopBy is the metric Top ranks by.
type TopBy string

// Top metrics.
const (
	TopByBytes TopBy = "bytes"
	TopByCount TopBy = "count"
)

// TopQuery selects the largest descendants of a prefix at a depth
// below it. A zero field takes the server's default: depth 1, limit 25
// (at most 1000), by bytes, no minimum.
type TopQuery struct {
	Prefix   string
	By       TopBy
	Depth    int
	Limit    int
	MinCount uint64
	MinBytes uint64
}

func (q TopQuery) values() url.Values {
	v := url.Values{queryPrefix: {q.Prefix}}
	setInt(v, "depth", q.Depth)
	setInt(v, "limit", q.Limit)
	if q.By != "" {
		v.Set("by", string(q.By))
	}
	setFilter(v, q.MinCount, q.MinBytes)

	return v
}

// TopRow is one ranked descendant.
type TopRow struct {
	Prefix           string `json:"prefix"`
	ObjectCountHuman string `json:"object_count_human"`
	TotalBytesHuman  string `json:"total_bytes_human"`
	ObjectCount      uint64 `json:"object_count"`
	TotalBytes       uint64 `json:"total_bytes"`
}

// TopResponse is the ranked descendants and the query that ranked
// them.
type TopResponse struct {
	Parent        string   `json:"parent"`
	By            TopBy    `json:"by"`
	RelativeDepth int      `json:"relative_depth"`
	Results       []TopRow `json:"results"`
}

// BatchStatsRequest is POST /api/inventories/{id}/stats:batch: up to
// the server's query_batch_max prefixes (default 1000).
type BatchStatsRequest struct {
	Prefixes     []string `json:"prefixes"`
	ShowTiers    bool     `json:"show_tiers,omitempty"`
	EstimateCost bool     `json:"estimate_cost,omitempty"`
}

// BatchStatsRow is one prefix's stats; Found is false, and the rest
// empty, for a prefix the index does not have.
type BatchStatsRow struct {
	Prefix           string        `json:"prefix"`
	Found            bool          `json:"found"`
	ObjectCount      uint64        `json:"object_count,omitempty"`
	TotalBytes       uint64        `json:"total_bytes,omitempty"`
	ObjectCountHuman string        `json:"object_count_human,omitempty"`
	TotalBytesHuman  string        `json:"total_bytes_human,omitempty"`
	TierBreakdown    []TierStats   `json:"tier_breakdown,omitempty"`
	CostEstimate     *CostEstimate `json:"cost_estimate,omitempty"`
	// NoStorageClass is as in StatsResponse.
	NoStorageClass bool `json:"no_storage_class,omitempty"`
	// Noncurrent is the noncurrent versions among the objects; nil when
	// the inventory doesn't say which they are.
	Noncurrent *Amount `json:"noncurrent,omitempty"`
}

// BatchStatsResponse is one row per requested prefix, in order.
type BatchStatsResponse struct {
	InventoryID string          `json:"inventory_id"`
	Rows        []BatchStatsRow `json:"rows"`
}

// InventoryStats returns a prefix's stats: GET
// /api/inventories/{id}/stats. ErrNotFound for an unknown inventory or
// prefix, ErrConflict when the inventory is not loaded.
func (c *Client) InventoryStats(ctx context.Context, id string, q StatsQuery) (StatsResponse, error) {
	var out StatsResponse
	err := c.do(ctx, request{method: http.MethodGet, path: inventoryPath(id) + "/stats", query: q.values(), out: &out})

	return out, err
}

// Stats is InventoryStats through GET /api/stats?inventory_id=.
func (c *Client) Stats(ctx context.Context, id string, q StatsQuery) (StatsResponse, error) {
	v := q.values()
	v.Set(queryInventoryID, id)

	var out StatsResponse
	err := c.do(ctx, request{method: http.MethodGet, path: "/api/stats", query: v, out: &out})

	return out, err
}

// Descendants returns one page of a prefix's descendants: GET
// /api/inventories/{id}/descendants.
func (c *Client) Descendants(ctx context.Context, id string, q DescendantsQuery) (DescendantsResponse, error) {
	var out DescendantsResponse
	err := c.do(ctx, request{method: http.MethodGet, path: inventoryPath(id) + "/descendants", query: q.values(), out: &out})

	return out, err
}

// InventoryTop ranks a prefix's descendants: GET
// /api/inventories/{id}/top.
func (c *Client) InventoryTop(ctx context.Context, id string, q TopQuery) (TopResponse, error) {
	var out TopResponse
	err := c.do(ctx, request{method: http.MethodGet, path: inventoryPath(id) + "/top", query: q.values(), out: &out})

	return out, err
}

// Top is InventoryTop through GET /api/top?inventory_id=.
func (c *Client) Top(ctx context.Context, id string, q TopQuery) (TopResponse, error) {
	v := q.values()
	v.Set(queryInventoryID, id)

	var out TopResponse
	err := c.do(ctx, request{method: http.MethodGet, path: "/api/top", query: v, out: &out})

	return out, err
}

// BatchStats returns many prefixes' stats in one call: POST
// /api/inventories/{id}/stats:batch. ErrTooLarge for a body over the
// server's limit.
func (c *Client) BatchStats(ctx context.Context, id string, req BatchStatsRequest) (BatchStatsResponse, error) {
	var out BatchStatsResponse
	err := c.do(ctx, request{method: http.MethodPost, path: inventoryPath(id) + "/stats:batch", in: req, out: &out})

	return out, err
}

// setInt sets key to n unless n is zero, the server's default.
func setInt(v url.Values, key string, n int) {
	if n != 0 {
		v.Set(key, strconv.Itoa(n))
	}
}

func setFilter(v url.Values, minCount, minBytes uint64) {
	if minCount > 0 {
		v.Set("min_count", strconv.FormatUint(minCount, 10))
	}
	if minBytes > 0 {
		v.Set("min_bytes", strconv.FormatUint(minBytes, 10))
	}
}
