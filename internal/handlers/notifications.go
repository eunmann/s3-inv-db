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

func (h *Handlers) collectNotifications(ctx context.Context) []client.Notification {
	out := make([]client.Notification, 0, 8)
	// Failures of a configuration whose auto-load is off are history.
	configs := h.autoLoadConfigs(ctx)
	for id, c := range configs {
		if c.LastPollError == "" {
			continue
		}
		out = append(out, client.Notification{
			Kind:    client.NotificationPoll,
			Title:   "Discovery poll failed",
			Message: c.LastPollError,
			Summary: summarizePollError(c.LastPollError),
			Target:  id,
			At:      c.LastPolledAt,
		})
	}
	infos := h.manager.List()
	for i := range infos {
		info := &infos[i]
		if info.AutoLoadFailureCount == 0 || info.Error == "" {
			continue
		}
		if _, on := configs[info.ID.ConfigID()]; !on {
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

// NotificationsAPI returns aggregated failure notifications for the
// page-level banner.
func (h *Handlers) NotificationsAPI(w http.ResponseWriter, r *http.Request) {
	WriteJSON(w, http.StatusOK, client.NotificationsResponse{Notifications: h.collectNotifications(r.Context())})
}

// NotificationsPartial renders the banner HTML; empty when nothing to surface.
func (h *Handlers) NotificationsPartial(w http.ResponseWriter, r *http.Request) {
	setHTMLHeaders(w)
	notifs := h.collectNotifications(r.Context())
	if len(notifs) == 0 {
		return
	}
	data := struct {
		Notifications []client.Notification
	}{Notifications: notifs}
	h.renderHTMLPartial(w, r, "notifications_banner.html", "render notifications", data)
}
