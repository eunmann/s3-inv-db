package handlers

import (
	"net/http"

	"github.com/eunmann/s3-inv-db/client"
)

// DiskBudgetAPI returns the current Tracker counters; zeros when no budget is set.
func (h *Handlers) DiskBudgetAPI(w http.ResponseWriter, _ *http.Request) {
	WriteJSON(w, http.StatusOK, client.DiskBudgetResponse{
		CapBytes:       h.tracker.Cap(),
		UsedBytes:      h.tracker.Used(),
		ReservedBytes:  h.tracker.Reserved(),
		HeadroomBytes:  h.tracker.Headroom(),
		AvailableBytes: h.tracker.Available(),
	})
}
