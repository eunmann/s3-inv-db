package handlers

import (
	"cmp"
	"context"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/eunmann/s3-inv-db/client"
)

// collectNotifications is what went wrong without anyone asking: the
// failed listing, and failed auto-loads.
func (h *Handlers) collectNotifications(ctx context.Context) []client.Notification {
	out := make([]client.Notification, 0, 8)
	if h.discovery.Enabled() {
		if _, listing, err := h.discovery.Snapshot(ctx); err == nil && listing.Err != nil {
			out = append(out, client.Notification{
				Kind:    client.NotificationListing,
				Title:   "S3 couldn't be listed",
				Message: listing.Err.Error(),
				Summary: summarizeListingError(listing.Err.Error()),
				Target:  h.s3SourceURI,
				At:      listing.FailedAt,
			})
		}
	}
	infos := h.manager.List()
	for i := range infos {
		info := &infos[i]
		// Failures of a configuration whose auto-load is off are history.
		if info.AutoLoadFailureCount == 0 || info.Error == "" || !h.autoLoads(info.ID.ConfigID()) {
			continue
		}
		title := "Auto-load failed"
		if info.AutoLoadBackoffUntil.After(time.Now()) {
			title += " (backing off)"
		}
		out = append(out, client.Notification{
			Kind:    client.NotificationLoad,
			Title:   title,
			Message: info.Error,
			Summary: summarizeBuildError(info.Error),
			Target:  string(info.ID),
			At:      info.LastAutoLoadFailedAt,
		})
	}
	slices.SortFunc(out, func(a, b client.Notification) int {
		return cmp.Or(b.At.Compare(a.At), strings.Compare(a.Target, b.Target))
	})

	return out
}

// NotificationsAPI returns what went wrong in the background.
func (h *Handlers) NotificationsAPI(w http.ResponseWriter, r *http.Request) {
	WriteJSON(w, http.StatusOK, client.NotificationsResponse{Notifications: h.collectNotifications(r.Context())})
}
