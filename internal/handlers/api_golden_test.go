package handlers_test

import (
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/google/go-cmp/cmp"
)

var updateGolden = flag.Bool("update", false, "rewrite testdata/api_golden.txt from the current handlers")

const apiGoldenFile = "testdata/api_golden.txt"

// volatileJSON matches the values that differ from run to run: times
// the handlers stamp, load durations, and index paths under t.TempDir.
var volatileJSON = regexp.MustCompile(`"(loaded_at|last_accessed_at|user_unloaded_at|path)":"[^"]*"|"load_duration_ns":[0-9]+`)

// jsonTime matches an RFC 3339 time, which the stores read back in the
// machine's zone.
var jsonTime = regexp.MustCompile(`"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+(Z|[+-][0-9]{2}:[0-9]{2})"`)

func stableJSON(body string) string {
	body = volatileJSON.ReplaceAllStringFunc(body, func(m string) string {
		key, _, _ := strings.Cut(m, ":")

		return key + ":<volatile>"
	})

	return jsonTime.ReplaceAllStringFunc(body, func(m string) string {
		ts, err := time.Parse(time.RFC3339Nano, strings.Trim(m, `"`))
		if err != nil {
			return m
		}

		return `"` + ts.UTC().Format(time.RFC3339Nano) + `"`
	})
}

// apiCall is one request to a JSON route's handler, with the chi URL
// params the router would set.
type apiCall struct {
	handler     http.HandlerFunc
	method      string
	target      string
	contentType string
	body        string
	params      []string
}

func (c apiCall) serve(t *testing.T) string {
	t.Helper()
	var body io.Reader = http.NoBody
	if c.body != "" {
		body = strings.NewReader(c.body)
	}
	req := httptest.NewRequestWithContext(t.Context(), c.method, c.target, body)
	if c.contentType != "" {
		req.Header.Set("Content-Type", c.contentType)
	}
	w := httptest.NewRecorder()
	c.handler(w, chiCtxWithParams(req, c.params...))

	return fmt.Sprintf("%s %s\n%d %s\n%s", c.method, c.target, w.Code, w.Header().Get("Content-Type"), stableJSON(w.Body.String()))
}

// newGoldenAPIHandlers is the overview fixture plus a poll failure and
// an auto-load failure at fixed times, so every JSON route has
// something to say.
func newGoldenAPIHandlers(t *testing.T) *handlers.Handlers {
	t.Helper()
	h := newOverviewHandlersAt(t, "", []handlers.Option{handlers.WithAutoLoad(true)})
	at := time.Date(2026, 10, 27, 4, 0, 0, 0, time.UTC)
	if err := h.ManagerForTest().RecordAutoLoadFailure(t.Context(), runID(overviewRuns[3]), "boom", at, at.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	cfg := inventory.Config{Source: "src", Name: "inv", AutoLoad: true, RetentionCount: 2, LastPolledAt: at.Add(time.Minute), LastPollError: "poll boom"}
	if err := h.ConfigStoreForTest().Upsert(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	unload := jobs.Job{ID: "job-unload", InventoryID: runID(overviewRuns[3]), Kind: jobs.KindUnload, State: jobs.StateFailed}
	if err := h.JobStoreForTest().Upsert(t.Context(), unload); err != nil {
		t.Fatal(err)
	}

	return h
}

// TestAPI_JSONMatchesGolden pins the status, Content-Type and body of
// every JSON route, success and error, on seeded data. Run with
// -update to rewrite the golden file.
func TestAPI_JSONMatchesGolden(t *testing.T) {
	h := newGoldenAPIHandlers(t)
	older, newer := string(runID(overviewRuns[4])), string(runID(overviewRuns[1]))
	failed := string(runID(overviewRuns[3]))
	q := url.QueryEscape
	plainBody := fmt.Sprintf(`{"id":"plain","name":"Plain","path":%q}`, buildCostIndex(t, []costObj{{"p/x", 1 << 20, tiers.Standard}}))
	const form = "application/x-www-form-urlencoded"

	calls := []apiCall{
		{handler: h.ListConfigurationsAPI, method: http.MethodGet, target: "/api/configurations"},
		{handler: h.ListDiscoveredAPI, method: http.MethodGet, target: "/api/discovered"},
		{handler: h.GetInventoryAPI, method: http.MethodGet, target: "/api/inventories/" + newer, params: []string{"id", newer}},
		{handler: h.GetInventoryAPI, method: http.MethodGet, target: "/api/inventories/" + failed, params: []string{"id", failed}},
		{handler: h.GetInventoryAPI, method: http.MethodGet, target: "/api/inventories/nope", params: []string{"id", "nope"}},
		{handler: h.GetInventoryStatsAPI, method: http.MethodGet, target: "/api/inventories/" + newer + "/stats?prefix=a%2F&show_tiers=true&estimate_cost=true", params: []string{"id", newer}},
		{handler: h.GetInventoryStatsAPI, method: http.MethodGet, target: "/api/inventories/" + newer + "/stats?prefix=", params: []string{"id", newer}},
		{handler: h.GetInventoryStatsAPI, method: http.MethodGet, target: "/api/inventories/" + newer + "/stats?prefix=zzz%2F", params: []string{"id", newer}},
		{handler: h.GetInventoryStatsAPI, method: http.MethodGet, target: "/api/inventories/" + failed + "/stats?prefix=", params: []string{"id", failed}},
		{handler: h.GetStatsAPI, method: http.MethodGet, target: "/api/stats?inventory_id=" + q(newer) + "&prefix=&estimate_cost=true"},
		{handler: h.GetStatsAPI, method: http.MethodGet, target: "/api/stats?inventory_id=" + q(newer)},
		{handler: h.GetDescendantsAPI, method: http.MethodGet, target: "/api/inventories/" + newer + "/descendants?prefix=&depth=1", params: []string{"id", newer}},
		{handler: h.GetDescendantsAPI, method: http.MethodGet, target: "/api/inventories/" + newer + "/descendants?prefix=&depth=1&limit=1&offset=1&min_count=1", params: []string{"id", newer}},
		{handler: h.GetDescendantsAPI, method: http.MethodGet, target: "/api/inventories/" + newer + "/descendants?prefix=&depth=0", params: []string{"id", newer}},
		{handler: h.GetTopAPI, method: http.MethodGet, target: "/api/inventories/" + newer + "/top?prefix=&depth=1&by=count&min_bytes=1", params: []string{"id", newer}},
		{handler: h.GetTopAPI, method: http.MethodGet, target: "/api/top?inventory_id=" + q(newer) + "&prefix=&limit=1"},
		{handler: h.GetTopAPI, method: http.MethodGet, target: "/api/top?inventory_id=" + q(newer) + "&by=name"},
		{
			handler: h.PostBatchStatsAPI, method: http.MethodPost, target: "/api/inventories/" + newer + "/stats:batch", params: []string{"id", newer},
			contentType: "application/json", body: `{"prefixes":["a/","zzz/",""],"show_tiers":true,"estimate_cost":true}`,
		},
		{
			handler: h.PostBatchStatsAPI, method: http.MethodPost, target: "/api/inventories/" + newer + "/stats:batch", params: []string{"id", newer},
			contentType: "application/json", body: `{"prefixes":["a/"],"estimate_cost":true}`,
		},
		{
			handler: h.PostBatchStatsAPI, method: http.MethodPost, target: "/api/inventories/" + newer + "/stats:batch", params: []string{"id", newer},
			contentType: "application/json", body: `{"prefixes":[]}`,
		},
		{handler: h.BrowseLevelAPI, method: http.MethodGet, target: "/api/browse?inventory_id=" + q(newer) + "&sort=cost"},
		{handler: h.BrowseLevelAPI, method: http.MethodGet, target: "/api/browse?inventory_id=" + q(newer) + "&prefix=a%2F&page_size=1&direct=true"},
		{handler: h.BrowseLevelAPI, method: http.MethodGet, target: "/api/browse?inventory_id=" + q(newer) + "&prefix=zzz%2F"},
		{handler: h.BrowseLevelAPI, method: http.MethodGet, target: "/api/browse"},
		{handler: h.CompareLevelAPI, method: http.MethodGet, target: "/api/compare?from=" + q(older) + "&to=" + q(newer) + "&show_unchanged=true"},
		{handler: h.CompareLevelAPI, method: http.MethodGet, target: "/api/compare?from=" + q(older) + "&to=" + q(newer) + "&sort=status&page_size=1"},
		{handler: h.CompareLevelAPI, method: http.MethodGet, target: "/api/compare?from=" + q(older) + "&to=" + q(newer) + "&prefix=zzz%2F"},
		{handler: h.CompareLevelAPI, method: http.MethodGet, target: "/api/compare?from=" + q(older)},
		{handler: h.BrowseLevelAPI, method: http.MethodGet, target: "/api/browse?inventory_id=" + q(newer) + "&compare_with=" + q(older)},
		{handler: h.BrowseLevelAPI, method: http.MethodGet, target: "/api/browse?inventory_id=" + q(newer) + "&compare_with=other%2Finv%2Fr"},
		{handler: h.SpaceAPI, method: http.MethodGet, target: "/api/space?inventory_id=" + q(newer)},
		{handler: h.SpaceAPI, method: http.MethodGet, target: "/api/space?inventory_id=" + q(newer) + "&prefix=zzz%2F"},
		{handler: h.SpaceAPI, method: http.MethodGet, target: "/api/space?inventory_id=" + q(newer) + "&limit=0"},
		{handler: h.SpaceAPI, method: http.MethodGet, target: "/api/space"},
		{handler: h.ChangesAPI, method: http.MethodGet, target: "/api/changes?from=" + q(older) + "&to=" + q(newer)},
		{handler: h.ChangesAPI, method: http.MethodGet, target: "/api/changes?from=" + q(older) + "&to=" + q(newer) + "&prefix=zzz%2F"},
		{handler: h.ChangesAPI, method: http.MethodGet, target: "/api/changes?from=" + q(older) + "&to=" + q(failed)},
		{handler: h.ChangesAPI, method: http.MethodGet, target: "/api/changes?from=" + q(older) + "&to=other%2Finv%2Fr"},
		{handler: h.ChangesAPI, method: http.MethodGet, target: "/api/changes?from=" + q(older)},
		{handler: h.DiskBudgetAPI, method: http.MethodGet, target: "/api/disk-budget"},
		{handler: h.NotificationsAPI, method: http.MethodGet, target: "/api/notifications"},
		{handler: h.RegisterInventoryAPI, method: http.MethodPost, target: "/api/inventories", contentType: "application/json", body: plainBody},
		{handler: h.RegisterInventoryAPI, method: http.MethodPost, target: "/api/inventories", contentType: "application/json", body: plainBody},
		{handler: h.RegisterInventoryAPI, method: http.MethodPost, target: "/api/inventories", contentType: "application/json", body: `{"id":"x"}`},
		{handler: h.LoadInventoryAPI, method: http.MethodPost, target: "/api/inventories/plain/load", params: []string{"id", "plain"}},
		{handler: h.LoadInventoryAPI, method: http.MethodPost, target: "/api/inventories/plain/load", params: []string{"id", "plain"}},
		{handler: h.SetPinAPI, method: http.MethodPost, target: "/api/inventories/plain/pin", params: []string{"id", "plain"}, contentType: form, body: "pinned=true"},
		{handler: h.SetPinAPI, method: http.MethodPost, target: "/api/inventories/nope/pin", params: []string{"id", "nope"}, contentType: form, body: "pinned=true"},
		{handler: h.GetInventoryAPI, method: http.MethodGet, target: "/api/inventories/plain", params: []string{"id", "plain"}},
		{handler: h.UnloadInventoryAPI, method: http.MethodPost, target: "/api/inventories/plain/unload", params: []string{"id", "plain"}},
		{handler: h.DeleteInventoryAPI, method: http.MethodDelete, target: "/api/inventories/plain", params: []string{"id", "plain"}},
		{handler: h.DeleteInventoryAPI, method: http.MethodDelete, target: "/api/inventories/plain", params: []string{"id", "plain"}},
		{
			handler: h.SetAutoLoadConfigAPI, method: http.MethodPost, target: "/api/configurations/src/inv/auto-load", params: []string{"src", "src", "name", "inv"},
			contentType: form, body: "auto_load=on&retention=3",
		},
		{
			handler: h.SetAutoLoadConfigAPI, method: http.MethodPost, target: "/api/configurations/src/inv/auto-load", params: []string{"src", "src", "name", "inv"},
			contentType: form, body: "retention=0",
		},
		{handler: h.CancelJob, method: http.MethodPost, target: "/api/jobs/no-such-job/cancel", params: []string{"id", "no-such-job"}},
		{handler: h.RetryJob, method: http.MethodPost, target: "/api/jobs/no-such-job/retry", params: []string{"id", "no-such-job"}},
		{handler: h.RetryJob, method: http.MethodPost, target: "/api/jobs/job-unload/retry", params: []string{"id", "job-unload"}},
	}

	got := make([]string, 0, len(calls))
	for _, c := range calls {
		got = append(got, c.serve(t))
	}
	compareGolden(t, strings.Join(got, "\n"))
}

func compareGolden(t *testing.T, got string) {
	t.Helper()
	if *updateGolden {
		if err := os.MkdirAll(filepath.Dir(apiGoldenFile), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(apiGoldenFile, []byte(got), 0o600); err != nil {
			t.Fatal(err)
		}

		return
	}
	want, err := os.ReadFile(apiGoldenFile)
	if err != nil {
		t.Fatalf("read golden (run with -update to create it): %v", err)
	}
	if diff := cmp.Diff(string(want), got); diff != "" {
		t.Errorf("JSON API responses differ from %s (-want +got):\n%s", apiGoldenFile, diff)
	}
}
