package client

import (
	"context"
	"net/http"
	"net/url"
)

// SpaceQuery asks where the bytes under a prefix of one run are. Limit
// is the most prefixes to list; 0 takes the server's default, 20 (at
// most 1000).
type SpaceQuery struct {
	InventoryID string
	Prefix      string
	Limit       int
}

func (q SpaceQuery) values() url.Values {
	v := url.Values{queryInventoryID: {q.InventoryID}, queryPrefix: {q.Prefix}}
	setInt(v, "limit", q.Limit)

	return v
}

// SpaceResponse splits a prefix's objects over a few prefixes below it,
// at any depth: each is in exactly one part or in Rest, so they add up
// to Total. Costs are rounded one by one, so theirs may differ from
// Total's by microdollars.
type SpaceResponse struct {
	InventoryID string `json:"inventory_id"`
	Prefix      string `json:"prefix"`
	// Parts are the prefixes with the most bytes of their own, largest
	// first. Empty when the bytes are spread evenly over many prefixes:
	// parts that hold under 10% together are listed only if each holds 5%.
	Parts []SpacePart `json:"parts"`
	Total Amount      `json:"total"`
	// Rest is what no part holds.
	Rest Amount `json:"rest"`
	// MinBytes is the least a part's own bytes may be: every prefix with
	// as many outside the parts below it is listed.
	MinBytes uint64 `json:"min_bytes"`
	// AllDirect is set when every part is a child of the prefix, so the
	// children say as much.
	AllDirect bool `json:"all_direct"`
	// Children is the prefix's child prefixes, and LargestChildBytes the
	// most one of them holds, 0 when that is under 0.1%: how evenly the
	// bytes are spread when there are no parts.
	Children          uint64 `json:"children"`
	LargestChildBytes uint64 `json:"largest_child_bytes"`
	// UnpricedTiers is as in CostEstimate, for Total.
	UnpricedTiers []string `json:"unpriced_tiers,omitempty"`
	// NoStorageClass is as in StatsResponse.
	NoStorageClass bool `json:"no_storage_class,omitempty"`
}

// SpacePart is one prefix of a SpaceResponse.
type SpacePart struct {
	Prefix string `json:"prefix"`
	// Own is what it holds outside the parts below it.
	Own Amount `json:"own"`
	// ObjectCount and TotalBytes are all it holds.
	ObjectCount uint64 `json:"object_count"`
	TotalBytes  uint64 `json:"total_bytes"`
	// Children is its child prefixes.
	Children uint64 `json:"children"`
}

// ChangesQuery asks what changed under a prefix from one run to another
// of the same configuration. Limit is as in SpaceQuery.
type ChangesQuery struct {
	From   string
	To     string
	Prefix string
	Limit  int
}

func (q ChangesQuery) values() url.Values {
	v := url.Values{"from": {q.From}, "to": {q.To}, queryPrefix: {q.Prefix}}
	setInt(v, "limit", q.Limit)

	return v
}

// ChangesResponse splits what changed under a prefix over a few prefixes
// below it, at any depth: with Rest, the parts add up to From and to To.
// Parts are ranked by bytes, so objects that only moved to another
// storage class are in no part of their own; From and To show them.
type ChangesResponse struct {
	Prefix string `json:"prefix"`
	// Parts are the prefixes whose own bytes changed most, largest change
	// first. Empty when nothing changed or the change is spread evenly.
	Parts []ChangesPart `json:"parts"`
	From  ChangesSide   `json:"from"`
	To    ChangesSide   `json:"to"`
	// Rest is what no part holds.
	Rest ChangesAmounts `json:"rest"`
	// MinBytes is the least a part's own bytes may have changed by; never
	// under 0.1% of the larger run's bytes at the prefix.
	MinBytes uint64 `json:"min_bytes"`
	// HasCost is set when both runs' storage classes are known; without
	// it costs are 0.
	HasCost bool `json:"has_cost"`
	// AllDirect is as in SpaceResponse.
	AllDirect bool `json:"all_direct"`
}

// ChangesSide is the compared prefix in one run.
type ChangesSide struct {
	InventoryID string `json:"inventory_id"`
	// Found is false when the run has no such prefix.
	Found bool        `json:"found"`
	Stats BrowseStats `json:"stats"`
	// Coverage is what the run's inventory covers.
	Coverage *Coverage `json:"coverage,omitempty"`
}

// ChangesPart is one prefix of a ChangesResponse.
type ChangesPart struct {
	Prefix string `json:"prefix"`
	// Status is "added" or "removed" when one run lacks the prefix, else
	// "changed".
	Status CompareStatus `json:"status"`
	// Own is what it holds outside the parts below it.
	Own ChangesAmounts `json:"own"`
	// BytesFrom and BytesTo are all it holds.
	BytesFrom uint64 `json:"bytes_from"`
	BytesTo   uint64 `json:"bytes_to"`
}

// ChangesAmounts is the same objects in both runs.
type ChangesAmounts struct {
	From Amount `json:"from"`
	To   Amount `json:"to"`
}

// Space says where the bytes under a prefix are: GET /api/space.
// ErrNotFound for an unknown inventory or prefix.
func (c *Client) Space(ctx context.Context, q SpaceQuery) (SpaceResponse, error) {
	var out SpaceResponse
	err := c.do(ctx, request{method: http.MethodGet, path: "/api/space", query: q.values(), out: &out})

	return out, err
}

// Changes says what changed under a prefix between two runs: GET
// /api/changes. ErrNotFound for an unknown inventory, or a prefix
// neither run has.
func (c *Client) Changes(ctx context.Context, q ChangesQuery) (ChangesResponse, error) {
	var out ChangesResponse
	err := c.do(ctx, request{method: http.MethodGet, path: "/api/changes", query: q.values(), out: &out})

	return out, err
}
