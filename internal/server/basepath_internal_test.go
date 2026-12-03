package server

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/rs/zerolog"
)

const testBasePath = "/admin/inventory"

func newBasePathServer(t *testing.T, base string) *Server {
	t.Helper()
	srv, err := New(t.Context(), Config{Addr: ":0", Logger: zerolog.Nop(), PriceTable: pricing.DefaultUSEast1Prices(), DB: testDB(t), BasePath: base})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	return srv
}

func get(t *testing.T, h http.Handler, target string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody))

	return w
}

// TestBasePath_RoutesAnswerUnderIt: every page, partial, API route,
// static asset and /metrics answers under the base path and 404s
// without it; /healthz answers at both.
func TestBasePath_RoutesAnswerUnderIt(t *testing.T) {
	router := newBasePathServer(t, testBasePath).Router()
	for path, want := range map[string]int{
		"/":                       http.StatusOK,
		"/inventories":            http.StatusOK,
		"/browse":                 http.StatusOK,
		"/compare":                http.StatusOK,
		"/help":                   http.StatusOK,
		"/partials/notifications": http.StatusOK,
		"/partials/drawer-close":  http.StatusServiceUnavailable, // no discovery configured
		"/static/tailwind.css":    http.StatusOK,
		"/static/help.js":         http.StatusOK,
		"/static/live.js":         http.StatusOK,
		"/static/htmx.min.js":     http.StatusOK,
		"/api/configurations":     http.StatusOK,
		"/api/summary":            http.StatusOK,
		"/api/disk-budget":        http.StatusOK,
		"/api/notifications":      http.StatusOK,
		"/metrics":                http.StatusOK,
		"/healthz":                http.StatusOK,
	} {
		if got := get(t, router, testBasePath+path).Code; got != want {
			t.Errorf("GET %s%s = %d, want %d", testBasePath, path, got, want)
		}
		if path == "/healthz" {
			continue
		}
		if w := get(t, router, path); w.Code != http.StatusNotFound {
			t.Errorf("GET %s without the base path = %d, want 404", path, w.Code)
		}
	}
	if got := get(t, router, "/healthz").Code; got != http.StatusOK {
		t.Errorf("GET /healthz at the root = %d, want 200", got)
	}
	if got := get(t, router, testBasePath).Code; got != http.StatusOK {
		t.Errorf("GET %s = %d, want the dashboard", testBasePath, got)
	}
}

// TestBasePath_PagesAndRedirects: pages link under the base path, and
// the old /stats URL redirects under it.
func TestBasePath_PagesAndRedirects(t *testing.T) {
	router := newBasePathServer(t, testBasePath).Router()
	page := get(t, router, testBasePath+"/").Body.String()
	for _, want := range []string{
		`<meta name="base-path" content="` + testBasePath + `">`,
		`href="` + testBasePath + `/static/tailwind.css?v=`,
		`hx-get="` + testBasePath + `/partials/notifications"`,
		`href="` + testBasePath + `/inventories"`,
	} {
		if !strings.Contains(page, want) {
			t.Errorf("dashboard lacks %s", want)
		}
	}
	if strings.Contains(page, `="/static`) || strings.Contains(page, `="/inventories"`) {
		t.Error("dashboard links outside the base path")
	}
	w := get(t, router, testBasePath+"/stats")
	if w.Code != http.StatusMovedPermanently || w.Header().Get("Location") != testBasePath+"/browse" {
		t.Errorf("/stats: %d to %q, want 301 to %s/browse", w.Code, w.Header().Get("Location"), testBasePath)
	}
}

// TestBasePath_JobStream: the SSE stream answers under the base path.
func TestBasePath_JobStream(t *testing.T) {
	ts := httptest.NewServer(newBasePathServer(t, testBasePath).Router())
	t.Cleanup(ts.Close)
	resp := openSSEStream(t, ts.URL+testBasePath+"/api/jobs/stream")
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("Content-Type = %q", ct)
	}
}

// TestBasePath_SameOriginUnchanged: a proxy that keeps the browser's
// Host passes the same-origin check under the base path; one that
// rewrites Host to the upstream's is refused.
func TestBasePath_SameOriginUnchanged(t *testing.T) {
	router := newBasePathServer(t, testBasePath).Router()
	post := func(host string) int {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "http://"+host+testBasePath+"/api/inventories/x", http.NoBody)
		req.Host = host
		req.Header.Set("Origin", "https://portal.example")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)

		return w.Code
	}
	if got := post("portal.example"); got == http.StatusForbidden {
		t.Error("same-origin request through a Host-keeping proxy was refused")
	}
	if got := post("127.0.0.1:8080"); got != http.StatusForbidden {
		t.Errorf("Host-rewriting proxy: status %d, want 403", got)
	}
}

func TestNew_RefusesInvalidBasePath(t *testing.T) {
	for _, base := range []string{"/", "admin", "/admin/", "/a b"} {
		_, err := New(t.Context(), Config{Addr: ":0", Logger: zerolog.Nop(), PriceTable: pricing.DefaultUSEast1Prices(), DB: testDB(t), BasePath: base})
		if !errors.Is(err, templates.ErrInvalidBasePath) {
			t.Errorf("New with base_path %q: %v, want ErrInvalidBasePath", base, err)
		}
	}
}

// TestBasePath_RootUnchanged: with no base path, routes answer at the
// root as before.
func TestBasePath_RootUnchanged(t *testing.T) {
	router := newBasePathServer(t, "").Router()
	for _, path := range []string{"/", "/help", "/static/live.js", "/healthz", "/metrics"} {
		if w := get(t, router, path); w.Code != http.StatusOK {
			t.Errorf("GET %s = %d, want 200", path, w.Code)
		}
	}
	body, err := io.ReadAll(get(t, router, "/").Body)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `<meta name="base-path" content="">`) {
		t.Error("dashboard lacks an empty base-path meta tag")
	}
}
