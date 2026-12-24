package server

import (
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/rs/zerolog"
)

func serve(t *testing.T, h http.Handler, method, target string, header map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), method, target, http.NoBody)
	for k, v := range header {
		if k == "Host" {
			req.Host = v
		}
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	return w
}

func TestSecurityHeaders_OnEveryAnswer(t *testing.T) {
	router := newBasePathServer(t, "").Router()
	for _, path := range []string{"/", "/nope", "/api/nope", "/static/live.js", "/healthz"} {
		h := get(t, router, path).Header()
		if h.Get("Content-Security-Policy") != "frame-ancestors 'none'" || h.Get("X-Content-Type-Options") != "nosniff" || h.Get("Referrer-Policy") != "same-origin" {
			t.Errorf("%s: headers %v", path, h)
		}
	}
}

func TestAllowedHosts(t *testing.T) {
	srv, err := New(t.Context(), Config{
		Addr: ":0", Logger: zerolog.Nop(), PriceTable: pricing.DefaultUSEast1Prices(), DB: testDB(t),
		BasePath: testBasePath, AllowedHosts: []string{"inv.example.com"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		host, path string
		want       int
	}{
		{"inv.example.com", "/", http.StatusOK},
		{"INV.example.com:8443", "/", http.StatusOK},
		{"evil.example", "/", http.StatusMisdirectedRequest},
		{"evil.example", "/api/configurations", http.StatusMisdirectedRequest},
		{"10.0.0.9:8080", "/healthz", http.StatusOK},
	} {
		w := serve(t, srv.Router(), http.MethodGet, testBasePath+tc.path, map[string]string{"Host": tc.host})
		if w.Code != tc.want {
			t.Errorf("%s from %s = %d, want %d", tc.path, tc.host, w.Code, tc.want)
		}
		if json := strings.HasPrefix(w.Header().Get("Content-Type"), "application/json"); tc.path == "/api/configurations" && !json {
			t.Errorf("refusal under /api is %q, want JSON", w.Header().Get("Content-Type"))
		}
	}
}

// Text answers are gzipped for a client that accepts it; the job stream
// never is, or its events would sit in the compressor.
func TestCompression_TextButNeverTheStream(t *testing.T) {
	ts := httptest.NewServer(newBasePathServer(t, "").Router())
	t.Cleanup(ts.Close)
	open := func(path string) *http.Response {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+path, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Accept-Encoding", "gzip")
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}

		return resp
	}
	for _, path := range []string{"/", "/static/tailwind.css", "/static/live.js", "/api/configurations"} {
		resp := open(path)
		if resp.Header.Get("Content-Encoding") != "gzip" {
			t.Errorf("%s: not gzipped", path)
			resp.Body.Close()

			continue
		}
		zr, err := gzip.NewReader(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if body, err := io.ReadAll(zr); err != nil || len(body) == 0 {
			t.Errorf("%s: %d bytes, %v", path, len(body), err)
		}
		resp.Body.Close()
	}
	stream := open("/api/jobs/stream")
	defer stream.Body.Close()
	first := make([]byte, 6)
	if _, err := io.ReadFull(stream.Body, first); err != nil || stream.Header.Get("Content-Encoding") != "" || string(first) != "retry:" {
		t.Errorf("stream: encoding %q, starts %q, %v", stream.Header.Get("Content-Encoding"), first, err)
	}
}

// HEAD answers wherever GET does, and doesn't open the job stream.
func TestHead_AnswersLikeGet(t *testing.T) {
	ts := httptest.NewServer(newBasePathServer(t, testBasePath).Router())
	t.Cleanup(ts.Close)
	for _, path := range []string{"/healthz", testBasePath + "/", testBasePath + "/browse", testBasePath + "/static/live.js", testBasePath + "/api/configurations", testBasePath + "/api/jobs/stream"} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, ts.URL+path, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("HEAD %s: %v", path, err)
		}
		resp.Body.Close()
		cancel()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("HEAD %s = %d, want 200", path, resp.StatusCode)
		}
	}
}

// A browser gets a page with the navigation for a missing address, htmx
// and scripts one line of text.
func TestNotFound_PageForBrowsers(t *testing.T) {
	router := newBasePathServer(t, testBasePath).Router()
	page := serve(t, router, http.MethodGet, testBasePath+"/nope", map[string]string{"Accept": "text/html,*/*"})
	if page.Code != http.StatusNotFound || !strings.Contains(page.Body.String(), "Page not found") || !strings.Contains(page.Body.String(), `href="`+testBasePath+`/inventories"`) {
		t.Errorf("browser: %d without the page and its navigation", page.Code)
	}
	for _, header := range []map[string]string{{"Accept": "text/html", "HX-Request": "true"}, {}} {
		w := serve(t, router, http.MethodGet, testBasePath+"/nope", header)
		if w.Code != http.StatusNotFound || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
			t.Errorf("%v: %d %s, want a plain-text 404", header, w.Code, w.Header().Get("Content-Type"))
		}
	}
}

func TestPagePanic_AnswersErrorPage(t *testing.T) {
	srv := newBasePathServer(t, "")
	h := recoverer(srv.handlers.InternalErrorPage)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }))
	w := serve(t, h, http.MethodGet, "/", map[string]string{"Accept": "text/html"})
	if w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), "Something went wrong") {
		t.Errorf("panic answered %d %.80q", w.Code, w.Body.String())
	}
}
