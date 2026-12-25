package handlers_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
)

func getNotifications(t *testing.T, h *handlers.Handlers) []client.Notification {
	t.Helper()
	w := httptest.NewRecorder()
	h.NotificationsAPI(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/notifications", http.NoBody))
	var resp client.NotificationsResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatal(err)
	}

	return resp.Notifications
}

func failAutoLoad(t *testing.T, h *handlers.Handlers, id inventory.ID, reason string, at, retry time.Time) {
	t.Helper()
	if err := h.ManagerForTest().Register(t.Context(), id, "inv", "/path"); err != nil {
		t.Fatal(err)
	}
	if err := h.ManagerForTest().RecordAutoLoadFailure(t.Context(), id, reason, at, retry); err != nil {
		t.Fatal(err)
	}
}

// Issues are ordered by when they happened, newest first, never by when
// a load is tried again; those of the same time by name.
func TestNotifications_NewestFirst(t *testing.T) {
	h := newWiredHandlers(t, nil, handlers.WithPolicies(inventory.Policies{Default: inventory.Policy{AutoLoad: true}}), handlers.WithAutoLoad(true))
	now := time.Now().Truncate(time.Second)
	failAutoLoad(t, h, "src/old/r", "boom", now.Add(-time.Hour), now.Add(time.Hour))
	for _, name := range []string{"c", "a", "b"} {
		failAutoLoad(t, h, inventory.ID("src/"+name+"/r"), "boom", now, time.Time{})
	}
	issues := getNotifications(t, h)
	got := make([]string, 0, len(issues))
	for _, n := range issues {
		got = append(got, n.Target+": "+n.Title)
	}
	want := []string{"src/a/r: Auto-load failed", "src/b/r: Auto-load failed", "src/c/r: Auto-load failed", "src/old/r: Auto-load failed (backing off)"}
	if !slices.Equal(got, want) {
		t.Errorf("order = %q, want %q", got, want)
	}
}

// An issue has a sentence beside the raw error.
func TestNotifications_Summary(t *testing.T) {
	h := newWiredHandlers(t, nil, handlers.WithPolicies(inventory.Policies{Default: inventory.Policy{AutoLoad: true}}), handlers.WithAutoLoad(true))
	failAutoLoad(t, h, "src/inv/2026-10-24T03-00Z", missingChunkErr, time.Now(), time.Time{})
	got := getNotifications(t, h)
	if len(got) != 1 || got[0].Message != missingChunkErr || !strings.HasPrefix(got[0].Summary, "An inventory data file is missing from S3") {
		t.Errorf("notifications %+v", got)
	}
}

// A failed listing is one issue, however many inventories it hides.
func TestNotifications_FailedListing(t *testing.T) {
	h := newDiscoveredHandlers(t, &fakeDiscoverer{listErr: errors.Join(errListDenied), bucket: "dst"}, &fakeBuilder{})
	getOverview(t, h) // the first visit lists S3
	got := getNotifications(t, h)
	if len(got) != 1 || got[0].Kind != client.NotificationListing || got[0].At.IsZero() || !strings.HasPrefix(got[0].Summary, "Access denied") {
		t.Errorf("notifications %+v", got)
	}
}

// Failures of auto-loads that no longer run aren't issues: the setting
// or the server's auto-loader was turned off after them.
func TestNotifications_OnlyWhileAutoLoadRuns(t *testing.T) {
	for _, tc := range []struct{ server, config, want bool }{{true, true, true}, {true, false, false}, {false, true, false}} {
		h := newWiredHandlers(t, nil, handlers.WithAutoLoad(tc.server),
			handlers.WithPolicies(inventory.Policies{ByConfig: map[string]inventory.Policy{"src/inv": {AutoLoad: tc.config}}}))
		failAutoLoad(t, h, "src/inv/2026-10-24T03-00Z", "boom", time.Now(), time.Time{})
		if got := len(getNotifications(t, h)) == 1; got != tc.want {
			t.Errorf("server auto-load %v, inventory's %v: issue = %v, want %v", tc.server, tc.config, got, tc.want)
		}
	}
}
