package handlers

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
)

// defaultBatchStatsMax bounds a single batch when no configured override
// is set. 1000 keeps a worst-case response within ~megabytes.
const defaultBatchStatsMax = 1000

// The batch body limit scales with the prefix cap so the count check
// never runs on an unbounded decode. S3 keys are at most 1024 bytes and
// JSON \u escaping expands a byte to at most six, plus quotes and comma.
const (
	batchBodyBytesPerPrefix = 6*1024 + 3
	batchBodyEnvelopeBytes  = 1024
)

// PostBatchStatsAPI runs N prefix lookups in one round-trip.
//
// The id path param identifies the inventory; the body carries the
// prefix list and optional tier/cost flags. Empty or oversize lists
// produce 400. Per-row missing prefixes are returned with Found=false
// rather than aborting the whole batch — partial visibility is more
// useful than an all-or-nothing failure.
func (h *Handlers) PostBatchStatsAPI(w http.ResponseWriter, r *http.Request) {
	id := inventory.ID(pathParam(r, "id"))
	if id == "" {
		id = inventory.ID(r.URL.Query().Get(paramInventoryID))
	}
	if id == "" {
		WriteJSONError(w, http.StatusBadRequest, "inventory_id is required")

		return
	}

	maxBatch := h.queryBatchMax
	if maxBatch <= 0 {
		maxBatch = defaultBatchStatsMax
	}
	r.Body = http.MaxBytesReader(w, r.Body, int64(maxBatch)*batchBodyBytesPerPrefix+batchBodyEnvelopeBytes)
	var req client.BatchStatsRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		if bodyTooLarge(err) {
			WriteJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")

			return
		}
		WriteJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON: %v", err))

		return
	}
	if len(req.Prefixes) == 0 {
		WriteJSONError(w, http.StatusBadRequest, "prefixes is required")

		return
	}
	if len(req.Prefixes) > maxBatch {
		WriteJSONError(w, http.StatusBadRequest, fmt.Sprintf("too many prefixes: %d > %d", len(req.Prefixes), maxBatch))

		return
	}

	rows := make([]client.BatchStatsRow, 0, len(req.Prefixes))
	err := h.manager.WithIndex(id, func(idx *indexread.Index) error {
		for _, p := range req.Prefixes {
			rows = append(rows, h.lookupBatchRow(idx, p, req.ShowTiers, req.EstimateCost))
		}

		return nil
	})
	if err != nil {
		mr := managerErrorStatus(err)
		WriteJSONError(w, mr.Status, mr.Message)

		return
	}

	WriteJSON(w, http.StatusOK, client.BatchStatsResponse{InventoryID: string(id), Rows: rows})
}

func (h *Handlers) lookupBatchRow(idx *indexread.Index, prefix string, showTiers, estimateCost bool) client.BatchStatsRow {
	pos, ok := idx.Lookup(prefix)
	if !ok {
		return client.BatchStatsRow{Prefix: prefix, Found: false}
	}
	stats := idx.Stats(pos)
	row := client.BatchStatsRow{
		Prefix:           prefix,
		Found:            true,
		ObjectCount:      stats.ObjectCount,
		TotalBytes:       stats.TotalBytes,
		ObjectCountHuman: humanfmt.CountUint64(stats.ObjectCount),
		TotalBytesHuman:  humanfmt.BytesUint64(stats.TotalBytes),
	}
	row.NoStorageClass = (showTiers || estimateCost) && idx.NoStorageClass()
	row.Noncurrent = h.noncurrentAt(idx, pos)
	if showTiers && idx.HasTierData() {
		breakdown := idx.TierBreakdown(pos)
		row.TierBreakdown = assembleTierStats(breakdown)
		if estimateCost {
			row.CostEstimate = h.computeCostEstimate(breakdown, true)
		}
	} else if estimateCost && !row.NoStorageClass {
		row.CostEstimate = h.computeCostEstimate(idx.TierBreakdown(pos), false)
	}

	return row
}
