package handlers

import (
	"errors"
	"net/http"

	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/rs/zerolog"
)

// RetryJob looks up a terminal-failure job and submits a fresh build
// for the same inventory. Returns 202 on success. Live or non-build
// jobs return 409; missing jobs return 404; non-3-part inventory IDs
// (registered placeholders) return 400.
func (h *Handlers) RetryJob(w http.ResponseWriter, r *http.Request) {
	id := jobs.ID(pathParam(r, "id"))
	if h.jobStore == nil {
		WriteJSONError(w, http.StatusServiceUnavailable, "job store not configured")

		return
	}
	prev, err := h.jobStore.Get(r.Context(), id)
	switch {
	case errors.Is(err, jobs.ErrStoreNotFound):
		WriteJSONError(w, http.StatusNotFound, "job not found")

		return
	case err != nil:
		zerolog.Ctx(r.Context()).Warn().Err(err).Stringer("job", id).Msg("look up job for retry")
		WriteJSONError(w, http.StatusInternalServerError, "look up job")

		return
	}
	prev = h.jobMgr.Settled(r.Context(), h.jobStore, prev)
	if prev.Kind != jobs.KindBuild {
		WriteJSONError(w, http.StatusConflict, "only build jobs can be retried")

		return
	}
	if !prev.State.IsTerminal() || prev.State == jobs.StateSucceeded {
		WriteJSONError(w, http.StatusConflict, "job is not in a retryable state")

		return
	}

	if !prev.InventoryID.Split().OK {
		WriteJSONError(w, http.StatusBadRequest, "inventory id is not a 3-part composite")

		return
	}
	err = h.buildRun(r.Context(), prev.InventoryID, &prev)
	if err != nil && !errors.Is(err, errRunLoaded) && !errors.Is(err, jobs.ErrDuplicateInventory) {
		respondBuildRunError(w, r, err, prev.InventoryID, WriteJSONError)

		return
	}
	w.WriteHeader(http.StatusAccepted)
}
