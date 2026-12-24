package client

import (
	"context"
	"net/http"
	"time"
)

// DiskBudgetResponse is the server's index disk budget; every field is
// zero when it runs without one.
type DiskBudgetResponse struct {
	CapBytes       uint64 `json:"cap_bytes"`
	UsedBytes      uint64 `json:"used_bytes"`
	ReservedBytes  uint64 `json:"reserved_bytes"`
	HeadroomBytes  uint64 `json:"headroom_bytes"`
	AvailableBytes uint64 `json:"available_bytes"`
}

// NotificationKind is what failed.
type NotificationKind string

// Notification kinds.
const (
	// NotificationListing is a failed listing of the server's source.
	NotificationListing NotificationKind = "listing"
	// NotificationLoad is a failed auto-load of a run.
	NotificationLoad NotificationKind = "load"
)

// Notification is one failure the server surfaces.
type Notification struct {
	At      time.Time        `json:"at"`
	Kind    NotificationKind `json:"kind"`
	Title   string           `json:"title"`
	Message string           `json:"message"`
	// Summary is Message as one sentence a user can act on.
	Summary string `json:"summary,omitempty"`
	// Target is the configuration ("<src>/<inv>") or the run ID.
	Target string `json:"target,omitempty"`
}

// NotificationsResponse lists failures, newest first.
type NotificationsResponse struct {
	Notifications []Notification `json:"notifications"`
}

// DiskBudget returns the index disk budget: GET /api/disk-budget.
func (c *Client) DiskBudget(ctx context.Context) (DiskBudgetResponse, error) {
	var out DiskBudgetResponse
	err := c.do(ctx, request{method: http.MethodGet, path: "/api/disk-budget", out: &out})

	return out, err
}

// Notifications returns the failed listings and auto-loads: GET
// /api/notifications.
func (c *Client) Notifications(ctx context.Context) (NotificationsResponse, error) {
	var out NotificationsResponse
	err := c.do(ctx, request{method: http.MethodGet, path: "/api/notifications", out: &out})

	return out, err
}
