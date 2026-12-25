package handlers

import (
	"fmt"
	"net/http"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
)

// How many prefixes a split lists.
const (
	defaultSplitParts = 20
	maxSplitParts     = 1000
)

// amount is stats, priced by their storage classes.
func (h *Handlers) amount(s indexread.Stats, classes []format.TierBreakdown) client.Amount {
	return client.Amount{ObjectCount: s.ObjectCount, TotalBytes: s.TotalBytes, MonthlyCostMicrodollars: h.prices.MonthlyTotal(classes)}
}

// noncurrent is the noncurrent part of a prefix, nil when old, its size,
// is unknown.
func (h *Handlers) noncurrent(old *indexread.Stats, classes []format.TierBreakdown) *client.Amount {
	if old == nil {
		return nil
	}
	a := h.amount(*old, format.AppendNoncurrent(nil, classes))

	return &a
}

// noncurrentAt is noncurrent for the prefix at pos.
func (h *Handlers) noncurrentAt(idx *indexread.Index, pos uint64) *client.Amount {
	old, ok := idx.Noncurrent(pos)
	if !ok {
		return nil
	}

	return h.noncurrent(&old, idx.TierBreakdown(pos))
}

// coverageJSON is what an index of src covers, nil when it isn't
// recorded.
func coverageJSON(src *format.Source) *client.Coverage {
	if src == nil {
		return nil
	}
	c := &client.Coverage{ScannedAt: src.ScannedAt, AllVersions: src.AllVersions}
	if !src.StorageClass {
		c.MissingColumns = append(c.MissingColumns, "StorageClass")
	}
	if !src.AccessTier {
		c.MissingColumns = append(c.MissingColumns, "IntelligentTieringAccessTier")
	}
	if src.AllVersions && !src.IsLatest {
		c.MissingColumns = append(c.MissingColumns, "IsLatest")
	}

	return c
}

func indexCoverage(idx *indexread.Index) *client.Coverage {
	src, ok := idx.Source()
	if !ok {
		return nil
	}

	return coverageJSON(&src)
}

// runTotalsJSON is t at today's prices, nil when the run was never
// loaded.
func (h *Handlers) runTotalsJSON(t *inventory.RunTotals) *client.RunTotals {
	if t == nil {
		return nil
	}

	return &client.RunTotals{
		ObjectCount:   t.ObjectCount,
		TotalBytes:    t.TotalBytes,
		Noncurrent:    h.noncurrent(t.Noncurrent, t.Tiers),
		TierBreakdown: assembleTierStats(t.Tiers),
		CostEstimate:  h.computeCostEstimate(t.Tiers, true),
		Coverage:      coverageJSON(t.Source),
	}
}

// SpaceAPI says where the bytes under a prefix are: a few prefixes at
// any depth and what they leave. Query: inventory_id, prefix, limit.
func (h *Handlers) SpaceAPI(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	id := inventory.ID(q.Get("inventory_id"))
	if id == "" {
		WriteJSONError(w, http.StatusBadRequest, "inventory_id is required")

		return
	}
	limit, err := parsePositiveInt(q, "limit", defaultSplitParts)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())

		return
	}
	var resp client.SpaceResponse
	err = h.manager.WithIndex(id, func(idx *indexread.Index) error {
		var err error
		resp, err = h.space(idx, q.Get("prefix"), min(limit, maxSplitParts))

		return err
	})
	if err != nil {
		respondManagerError(w, r, err, "space", WriteJSONError)

		return
	}
	resp.InventoryID = string(id)
	WriteJSON(w, http.StatusOK, resp)
}

func (h *Handlers) space(idx *indexread.Index, prefix string, maxParts int) (client.SpaceResponse, error) {
	pos, ok := idx.Lookup(prefix)
	if !ok {
		return client.SpaceResponse{}, errPrefixNotFound
	}
	split, err := idx.SplitSpace(pos, maxParts)
	if err != nil {
		return client.SpaceResponse{}, fmt.Errorf("split space: %w", err)
	}
	classes := idx.TierBreakdown(pos)
	resp := client.SpaceResponse{
		Prefix:   prefix,
		Parts:    make([]client.SpacePart, 0, len(split.Parts)),
		Total:    h.amount(split.Total, classes),
		Rest:     h.amount(split.Rest, split.RestTiers),
		MinBytes: split.MinBytes,

		LargestChildBytes: split.LargestChild,
		AllDirect:         true,
		Children:          split.Children,
		UnpricedTiers:     h.prices.Unpriced(classes),
		NoStorageClass:    idx.NoStorageClass(),
	}
	for i := range split.Parts {
		p := &split.Parts[i]
		name, err := idx.PrefixString(p.Pos)
		if err != nil {
			return client.SpaceResponse{}, fmt.Errorf("prefix string: %w", err)
		}
		resp.AllDirect = resp.AllDirect && p.Direct
		resp.Parts = append(resp.Parts, client.SpacePart{
			Prefix: name, Own: h.amount(p.Own, p.OwnTiers),
			ObjectCount: p.Total.ObjectCount, TotalBytes: p.Total.TotalBytes, Children: p.Children,
		})
	}

	return resp, nil
}

// ChangesAPI says what changed under a prefix between two runs: a few
// prefixes at any depth and what they leave. Query: from, to, prefix,
// limit.
func (h *Handlers) ChangesAPI(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	from, to := inventory.ID(q.Get("from")), inventory.ID(q.Get("to"))
	if from == "" || to == "" {
		WriteJSONError(w, http.StatusBadRequest, "from and to are required")

		return
	}
	if !sameConfig(from, to) {
		WriteJSONError(w, http.StatusBadRequest, "from and to must belong to the same inventory configuration")

		return
	}
	limit, err := parsePositiveInt(q, "limit", defaultSplitParts)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())

		return
	}
	var resp client.ChangesResponse
	err = h.manager.WithTwoIndexes(r.Context(), from, to, func(a, b *indexread.Index) error {
		var err error
		resp, err = h.changes(a, b, q.Get("prefix"), min(limit, maxSplitParts))

		return err
	})
	if err != nil {
		respondManagerError(w, r, err, "changes", WriteJSONError)

		return
	}
	resp.From.InventoryID, resp.To.InventoryID = string(from), string(to)
	WriteJSON(w, http.StatusOK, resp)
}

func (h *Handlers) changes(a, b *indexread.Index, prefix string, maxParts int) (client.ChangesResponse, error) {
	split, err := indexread.SplitChanges(a, b, prefix, maxParts)
	if err != nil {
		return client.ChangesResponse{}, fmt.Errorf("split changes: %w", err)
	}
	if !split.InBefore && !split.InAfter {
		return client.ChangesResponse{}, errPrefixNotFound
	}
	resp := client.ChangesResponse{
		Prefix:    prefix,
		Parts:     make([]client.ChangesPart, 0, len(split.Parts)),
		From:      h.changesSide(a, prefix),
		To:        h.changesSide(b, prefix),
		Rest:      h.changesAmounts(split.RestBefore, split.RestAfter),
		MinBytes:  split.MinBytes,
		HasCost:   !a.NoStorageClass() && !b.NoStorageClass(),
		AllDirect: true,
	}
	for i := range split.Parts {
		p := &split.Parts[i]
		status := client.CompareChanged
		switch {
		case !p.InBefore:
			status = client.CompareAdded
		case !p.InAfter:
			status = client.CompareRemoved
		}
		resp.AllDirect = resp.AllDirect && p.Direct
		resp.Parts = append(resp.Parts, client.ChangesPart{
			Prefix: p.Prefix, Status: status, Own: h.changesAmounts(p.OwnBefore, p.OwnAfter),
			BytesFrom: p.Before.TotalBytes, BytesTo: p.After.TotalBytes,
		})
	}

	return resp, nil
}

func (h *Handlers) changesAmounts(from, to indexread.SideOwn) client.ChangesAmounts {
	return client.ChangesAmounts{From: h.amount(from.Stats, from.Tiers), To: h.amount(to.Stats, to.Tiers)}
}

func (h *Handlers) changesSide(idx *indexread.Index, prefix string) client.ChangesSide {
	side := client.ChangesSide{Coverage: indexCoverage(idx)}
	side.Stats.HasTierData, side.Stats.NoStorageClass = idx.HasTierData(), idx.NoStorageClass()
	pos, ok := idx.Lookup(prefix)
	if !ok {
		return side
	}
	side.Found = true
	stats, classes := idx.Stats(pos), idx.TierBreakdown(pos)
	side.Stats.ObjectCount, side.Stats.TotalBytes = stats.ObjectCount, stats.TotalBytes
	side.Stats.Noncurrent = h.noncurrentAt(idx, pos)
	if len(classes) > 0 {
		side.Stats.TierBreakdown = assembleTierStats(classes)
		side.Stats.CostEstimate = h.computeCostEstimate(classes, true)
	}

	return side
}
