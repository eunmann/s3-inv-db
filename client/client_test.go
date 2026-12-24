package client_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/eunmann/s3-inv-db/client"
)

const (
	testBase = "/admin/inventory"
	// RunID needs escaping: slashes, a space and a '%'.
	runID      = "src/inv 1/2026%"
	runIDInURL = "src%2Finv%201%2F2026%25"
	formType   = "application/x-www-form-urlencoded"
	jsonType   = "application/json"
)

var errTransportDown = errors.New("transport down")

// recorded is what the fake server saw of one request.
type recorded struct {
	query       url.Values
	method      string
	path        string
	contentType string
	accept      string
	body        string
}

// newRecordingClient returns a client for a server under testBase that
// records each request and answers it with status and body.
func newRecordingClient(t *testing.T, status int, body string, opts ...client.Option) (*client.Client, *recorded) {
	t.Helper()
	var got recorded
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		got = recorded{
			method: r.Method, path: r.URL.EscapedPath(), query: r.URL.Query(),
			contentType: r.Header.Get("Content-Type"), accept: r.Header.Get("Accept"), body: string(b),
		}
		w.Header().Set("Content-Type", jsonType)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	c, err := client.New(srv.URL+testBase+"/", opts...)
	if err != nil {
		t.Fatal(err)
	}

	return c, &got
}

// errOnly drops a call's result, for tables of calls that check only
// the request.
func errOnly[T any](_ T, err error) error { return err }

func TestNew_RefusesInvalidBaseURL(t *testing.T) {
	for _, base := range []string{
		"", "localhost:8080", "/admin", "ftp://host", "http://", "http://host/?a=1", "http://host/?", "http://host/#x",
		"http://user:pass@host", "http://host/%zz",
	} {
		if _, err := client.New(base); !errors.Is(err, client.ErrInvalidBaseURL) {
			t.Errorf("New(%q) = %v, want ErrInvalidBaseURL", base, err)
		}
	}
}

func TestNew_AcceptsBaseURLs(t *testing.T) {
	for _, base := range []string{"http://host", "http://host:8080/", "https://portal.example/admin/inventory", "https://portal.example/admin/inventory/"} {
		if _, err := client.New(base); err != nil {
			t.Errorf("New(%q): %v", base, err)
		}
	}
}

// requestCase is one method call and the request it must send, its
// path below testBase.
type requestCase struct {
	name string
	call func(context.Context, *client.Client) error
	want recorded
}

func readRequestCases() []requestCase {
	inv := "/api/inventories/" + runIDInURL

	return []requestCase{
		{
			name: "inventory",
			call: func(ctx context.Context, c *client.Client) error { return errOnly(c.Inventory(ctx, runID)) },
			want: recorded{method: http.MethodGet, path: inv},
		},
		{
			name: "inventory_stats",
			call: func(ctx context.Context, c *client.Client) error {
				return errOnly(c.InventoryStats(ctx, runID, client.StatsQuery{Prefix: "a b/", ShowTiers: true, EstimateCost: true}))
			},
			want: recorded{
				method: http.MethodGet, path: inv + "/stats",
				query: url.Values{"prefix": {"a b/"}, "show_tiers": {"true"}, "estimate_cost": {"true"}},
			},
		},
		{
			name: "inventory_stats_root",
			call: func(ctx context.Context, c *client.Client) error {
				return errOnly(c.InventoryStats(ctx, runID, client.StatsQuery{}))
			},
			want: recorded{method: http.MethodGet, path: inv + "/stats", query: url.Values{"prefix": {""}}},
		},
		{
			name: "stats",
			call: func(ctx context.Context, c *client.Client) error {
				return errOnly(c.Stats(ctx, runID, client.StatsQuery{Prefix: "a/", EstimateCost: true}))
			},
			want: recorded{
				method: http.MethodGet, path: "/api/stats",
				query: url.Values{"inventory_id": {runID}, "prefix": {"a/"}, "estimate_cost": {"true"}},
			},
		},
		{
			name: "space",
			call: func(ctx context.Context, c *client.Client) error {
				return errOnly(c.Space(ctx, client.SpaceQuery{InventoryID: runID, Prefix: "a/", Limit: 5}))
			},
			want: recorded{
				method: http.MethodGet, path: "/api/space",
				query: url.Values{"inventory_id": {runID}, "prefix": {"a/"}, "limit": {"5"}},
			},
		},
		{
			name: "changes",
			call: func(ctx context.Context, c *client.Client) error {
				return errOnly(c.Changes(ctx, client.ChangesQuery{From: "s/i/1", To: "s/i/2"}))
			},
			want: recorded{
				method: http.MethodGet, path: "/api/changes",
				query: url.Values{"from": {"s/i/1"}, "to": {"s/i/2"}, "prefix": {""}},
			},
		},
		{
			name: "browse_compare_with",
			call: func(ctx context.Context, c *client.Client) error {
				return errOnly(c.Browse(ctx, client.BrowseQuery{InventoryID: runID, CompareWith: "s/i/1"}))
			},
			want: recorded{
				method: http.MethodGet, path: "/api/browse",
				query: url.Values{"inventory_id": {runID}, "prefix": {""}, "compare_with": {"s/i/1"}},
			},
		},
		{
			name: "descendants",
			call: func(ctx context.Context, c *client.Client) error {
				q := client.DescendantsQuery{Prefix: "a/", Depth: 2, Limit: 10, Offset: 20, MinCount: 3, MinBytes: 4}

				return errOnly(c.Descendants(ctx, runID, q))
			},
			want: recorded{
				method: http.MethodGet, path: inv + "/descendants",
				query: url.Values{"prefix": {"a/"}, "depth": {"2"}, "limit": {"10"}, "offset": {"20"}, "min_count": {"3"}, "min_bytes": {"4"}},
			},
		},
		{
			name: "descendants_defaults",
			call: func(ctx context.Context, c *client.Client) error {
				return errOnly(c.Descendants(ctx, runID, client.DescendantsQuery{}))
			},
			want: recorded{method: http.MethodGet, path: inv + "/descendants", query: url.Values{"prefix": {""}}},
		},
		{
			name: "inventory_top",
			call: func(ctx context.Context, c *client.Client) error {
				return errOnly(c.InventoryTop(ctx, runID, client.TopQuery{Prefix: "a/", By: client.TopByCount, Depth: 2, Limit: 5, MinBytes: 1}))
			},
			want: recorded{
				method: http.MethodGet, path: inv + "/top",
				query: url.Values{"prefix": {"a/"}, "by": {"count"}, "depth": {"2"}, "limit": {"5"}, "min_bytes": {"1"}},
			},
		},
		{
			name: "top",
			call: func(ctx context.Context, c *client.Client) error {
				return errOnly(c.Top(ctx, runID, client.TopQuery{}))
			},
			want: recorded{method: http.MethodGet, path: "/api/top", query: url.Values{"inventory_id": {runID}, "prefix": {""}}},
		},
		{
			name: "discovered",
			call: func(ctx context.Context, c *client.Client) error { return errOnly(c.Discovered(ctx)) },
			want: recorded{method: http.MethodGet, path: "/api/discovered"},
		},
		{
			name: "configurations",
			call: func(ctx context.Context, c *client.Client) error { return errOnly(c.Configurations(ctx)) },
			want: recorded{method: http.MethodGet, path: "/api/configurations"},
		},
		{
			name: "browse",
			call: func(ctx context.Context, c *client.Client) error {
				q := client.BrowseQuery{InventoryID: runID, Prefix: "a/", Sort: "cost", Dir: "asc", Page: 2, PageSize: 50, Direct: true}

				return errOnly(c.Browse(ctx, q))
			},
			want: recorded{
				method: http.MethodGet, path: "/api/browse",
				query: url.Values{"inventory_id": {runID}, "prefix": {"a/"}, "sort": {"cost"}, "dir": {"asc"}, "page": {"2"}, "page_size": {"50"}, "direct": {"true"}},
			},
		},
		{
			name: "compare",
			call: func(ctx context.Context, c *client.Client) error {
				q := client.CompareQuery{From: "s/i/1", To: "s/i/2", Prefix: "a/", Sort: "status", ShowUnchanged: true}

				return errOnly(c.Compare(ctx, q))
			},
			want: recorded{
				method: http.MethodGet, path: "/api/compare",
				query: url.Values{"from": {"s/i/1"}, "to": {"s/i/2"}, "prefix": {"a/"}, "sort": {"status"}, "show_unchanged": {"true"}},
			},
		},
		{
			name: "disk_budget",
			call: func(ctx context.Context, c *client.Client) error { return errOnly(c.DiskBudget(ctx)) },
			want: recorded{method: http.MethodGet, path: "/api/disk-budget"},
		},
		{
			name: "notifications",
			call: func(ctx context.Context, c *client.Client) error { return errOnly(c.Notifications(ctx)) },
			want: recorded{method: http.MethodGet, path: "/api/notifications"},
		},
	}
}

func actionRequestCases() []requestCase {
	inv := "/api/inventories/" + runIDInURL
	on := true

	return []requestCase{
		{
			name: "batch_stats",
			call: func(ctx context.Context, c *client.Client) error {
				return errOnly(c.BatchStats(ctx, runID, client.BatchStatsRequest{Prefixes: []string{"a/", ""}, ShowTiers: true}))
			},
			want: recorded{method: http.MethodPost, path: inv + "/stats:batch", contentType: jsonType, body: `{"prefixes":["a/",""],"show_tiers":true}`},
		},
		{
			name: "register",
			call: func(ctx context.Context, c *client.Client) error {
				return errOnly(c.Register(ctx, client.RegisterInventoryRequest{ID: "plain", Name: "Plain", Path: "/data/idx"}))
			},
			want: recorded{method: http.MethodPost, path: "/api/inventories", contentType: jsonType, body: `{"id":"plain","name":"Plain","path":"/data/idx"}`},
		},
		{
			name: "load",
			call: func(ctx context.Context, c *client.Client) error { return errOnly(c.Load(ctx, runID)) },
			want: recorded{method: http.MethodPost, path: inv + "/load"},
		},
		{
			name: "unload",
			call: func(ctx context.Context, c *client.Client) error { return errOnly(c.Unload(ctx, runID)) },
			want: recorded{method: http.MethodPost, path: inv + "/unload"},
		},
		{
			name: "delete",
			call: func(ctx context.Context, c *client.Client) error { return c.Delete(ctx, runID) },
			want: recorded{method: http.MethodDelete, path: inv},
		},
		{
			name: "set_pinned",
			call: func(ctx context.Context, c *client.Client) error { return c.SetPinned(ctx, runID, false) },
			want: recorded{method: http.MethodPost, path: inv + "/pin", contentType: formType, body: "pinned=false"},
		},
		{
			name: "set_auto_load",
			call: func(ctx context.Context, c *client.Client) error {
				return c.SetAutoLoad(ctx, "src bucket", "inv/1", client.AutoLoadSettings{AutoLoad: &on, Retention: 3})
			},
			want: recorded{
				method: http.MethodPost, path: "/api/configurations/src%20bucket/inv%2F1/auto-load",
				contentType: formType, body: "auto_load=on&retention=3",
			},
		},
		{
			name: "set_auto_load_retention_only",
			call: func(ctx context.Context, c *client.Client) error {
				return c.SetAutoLoad(ctx, "src", "inv", client.AutoLoadSettings{Retention: 2})
			},
			want: recorded{method: http.MethodPost, path: "/api/configurations/src/inv/auto-load", contentType: formType, body: "retention=2"},
		},
		{
			name: "refresh",
			call: func(ctx context.Context, c *client.Client) error { return errOnly(c.Refresh(ctx)) },
			want: recorded{method: http.MethodPost, path: "/api/indexes/refresh"},
		},
		{
			name: "cancel_job",
			call: func(ctx context.Context, c *client.Client) error { return c.CancelJob(ctx, "ab/cd") },
			want: recorded{method: http.MethodPost, path: "/api/jobs/ab%2Fcd/cancel"},
		},
		{
			name: "retry_job",
			call: func(ctx context.Context, c *client.Client) error { return c.RetryJob(ctx, "abcd") },
			want: recorded{method: http.MethodPost, path: "/api/jobs/abcd/retry"},
		},
	}
}

// TestRequests: each method sends its route's method, escaped path,
// query and body, under the base URL's path.
func TestRequests(t *testing.T) {
	for _, tt := range append(readRequestCases(), actionRequestCases()...) {
		t.Run(tt.name, func(t *testing.T) {
			body := "{}"
			if tt.name == "discovered" {
				body = "[]"
			}
			c, got := newRecordingClient(t, http.StatusOK, body)
			if err := tt.call(t.Context(), c); err != nil {
				t.Fatal(err)
			}
			want := tt.want
			want.path = testBase + want.path
			want.accept = jsonType
			if want.query == nil {
				want.query = url.Values{}
			}
			if !reflect.DeepEqual(*got, want) {
				t.Errorf("request\n got %+v\nwant %+v", *got, want)
			}
		})
	}
}

// TestDecodesResponse: a response's fields reach the returned value.
func TestDecodesResponse(t *testing.T) {
	c, _ := newRecordingClient(t, http.StatusOK,
		`{"inventory_id":"s/i/r","rows":[{"prefix":"a/","found":true,"object_count":2,"total_bytes":5,"object_count_human":"2","total_bytes_human":"5 B",`+
			`"tier_breakdown":[{"tier_name":"STANDARD","object_count_human":"2","bytes_human":"5 B","object_count":2,"bytes":5}],`+
			`"cost_estimate":{"total_formatted":"$0.00","total_microdollars":1}},{"prefix":"b/","found":false}]}`+"\n")
	got, err := c.BatchStats(t.Context(), "s/i/r", client.BatchStatsRequest{Prefixes: []string{"a/", "b/"}})
	if err != nil {
		t.Fatal(err)
	}
	want := client.BatchStatsResponse{InventoryID: "s/i/r", Rows: []client.BatchStatsRow{
		{
			Prefix: "a/", Found: true, ObjectCount: 2, TotalBytes: 5, ObjectCountHuman: "2", TotalBytesHuman: "5 B",
			TierBreakdown: []client.TierStats{{TierName: "STANDARD", ObjectCountHuman: "2", BytesHuman: "5 B", ObjectCount: 2, Bytes: 5}},
			CostEstimate:  &client.CostEstimate{TotalFormatted: "$0.00", TotalMicrodollars: 1},
		},
		{Prefix: "b/"},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("decoded\n got %+v\nwant %+v", got, want)
	}
}

func TestHeaders(t *testing.T) {
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		_, _ = io.WriteString(w, "{}")
	}))
	t.Cleanup(srv.Close)

	c, err := client.New(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DiskBudget(t.Context()); err != nil {
		t.Fatal(err)
	}
	if ua := got.Get("User-Agent"); ua != client.DefaultUserAgent {
		t.Errorf("default User-Agent %q, want %q", ua, client.DefaultUserAgent)
	}

	c, err = client.New(srv.URL,
		client.WithUserAgent("portal/1.0"), client.WithHeader("Authorization", "Bearer t"),
		client.WithHeader("X-Team", "a"), client.WithHeader("X-Team", "b"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DiskBudget(t.Context()); err != nil {
		t.Fatal(err)
	}
	if ua := got.Get("User-Agent"); ua != "portal/1.0" {
		t.Errorf("User-Agent %q", ua)
	}
	if a := got.Get("Authorization"); a != "Bearer t" {
		t.Errorf("Authorization %q", a)
	}
	if team := got.Values("X-Team"); !reflect.DeepEqual(team, []string{"a", "b"}) {
		t.Errorf("X-Team %q", team)
	}
}

// roundTripFunc is an http.RoundTripper from a function.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWithHTTPClient_CarriesRequests(t *testing.T) {
	hc := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, errTransportDown })}
	c, err := client.New("http://inventory.internal", client.WithHTTPClient(hc))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Notifications(t.Context()); !errors.Is(err, errTransportDown) {
		t.Errorf("err = %v, want the transport's error", err)
	}
}

func TestStrictDecoding(t *testing.T) {
	const body = `{"cap_bytes":1,"new_field":true}`
	c, _ := newRecordingClient(t, http.StatusOK, body)
	got, err := c.DiskBudget(t.Context())
	if err != nil || got.CapBytes != 1 {
		t.Errorf("lenient: %+v, %v", got, err)
	}
	c, _ = newRecordingClient(t, http.StatusOK, body, client.WithStrictDecoding())
	if _, err := c.DiskBudget(t.Context()); err == nil || !strings.Contains(err.Error(), "new_field") {
		t.Errorf("strict: err = %v, want the unknown field named", err)
	}
}

// TestReusesConnectionAfterDecode: bytes after the decoded JSON value,
// such as a chunked body's tail, are read so the next call reuses the
// keep-alive connection.
func TestReusesConnectionAfterDecode(t *testing.T) {
	var conns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"cap_bytes":1}`+strings.Repeat(" ", 64<<10))
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	c, err := client.New(srv.URL, client.WithHTTPClient(srv.Client()))
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := c.DiskBudget(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if n := conns.Load(); n != 1 {
		t.Errorf("3 calls opened %d connections, want 1", n)
	}
}

func TestMalformedResponse(t *testing.T) {
	c, _ := newRecordingClient(t, http.StatusOK, `{"cap_bytes":`)
	if _, err := c.DiskBudget(t.Context()); err == nil {
		t.Error("a truncated body decoded without error")
	}
}
