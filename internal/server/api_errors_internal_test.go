package server

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestAPIRecoverer_AnswersJSON: a panic in an /api handler is a JSON
// 500, and http.ErrAbortHandler still aborts the response.
func TestAPIRecoverer_AnswersJSON(t *testing.T) {
	h := recoverer(apiInternalError)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/x", http.NoBody))
	if w.Code != http.StatusInternalServerError || strings.TrimSpace(w.Body.String()) != `{"error":"internal server error"}` {
		t.Errorf("panic answered %d %q, want a JSON 500", w.Code, w.Body.String())
	}

	abort := recoverer(apiInternalError)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	defer func() {
		rvr := recover()
		if err, ok := rvr.(error); !ok || !errors.Is(err, http.ErrAbortHandler) {
			t.Errorf("recovered %v, want http.ErrAbortHandler re-raised", rvr)
		}
	}()
	abort.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/x", http.NoBody))
}

// TestAPIErrors_RouterAndMiddlewareAnswerJSON: the answers the router
// and middleware give under /api (no such route, wrong method, a
// cross-origin refusal) are JSON errors, at the root and under a base
// path, while the pages and partials keep their plain-text ones.
func TestAPIErrors_RouterAndMiddlewareAnswerJSON(t *testing.T) {
	for _, base := range []string{"", testBasePath} {
		router := newBasePathServer(t, base).Router()
		serve := func(method, path, origin string) *httptest.ResponseRecorder {
			req := httptest.NewRequestWithContext(t.Context(), method, "http://"+localhostHost+base+path, http.NoBody)
			if origin != "" {
				req.Header.Set("Origin", origin)
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)

			return w
		}
		for _, tc := range []struct {
			method, path, origin string
			status               int
			body, allow          string
		}{
			{http.MethodGet, "/api/nope", "", http.StatusNotFound, `{"error":"no such API route"}`, ""},
			{http.MethodGet, "/api", "", http.StatusNotFound, `{"error":"no such API route"}`, ""},
			{http.MethodGet, "/api/jobs/j1/cancel", "", http.StatusMethodNotAllowed, `{"error":"method not allowed"}`, "POST"},
			{http.MethodPut, "/api/inventories/x", "", http.StatusMethodNotAllowed, `{"error":"method not allowed"}`, "GET, HEAD, DELETE"},
			{http.MethodPost, "/api/inventories/x/load", "https://evil.example", http.StatusForbidden, `{"error":"cross-origin request rejected"}`, ""},
		} {
			w := serve(tc.method, tc.path, tc.origin)
			name := tc.method + " " + base + tc.path
			if w.Code != tc.status || w.Header().Get("Content-Type") != "application/json" || strings.TrimSpace(w.Body.String()) != tc.body {
				t.Errorf("%s: %d %q %q, want %d JSON %s", name, w.Code, w.Header().Get("Content-Type"), w.Body.String(), tc.status, tc.body)
			}
			if got := strings.Join(w.Header().Values("Allow"), ", "); got != tc.allow {
				t.Errorf("%s: Allow %q, want %q", name, got, tc.allow)
			}
		}
		for _, tc := range []struct {
			method, path, origin string
			status               int
		}{
			{http.MethodGet, "/nope", "", http.StatusNotFound},
			{http.MethodPost, "/partials/discovered/s/i/r/pin", "https://evil.example", http.StatusForbidden},
		} {
			w := serve(tc.method, tc.path, tc.origin)
			if w.Code != tc.status || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
				t.Errorf("%s %s%s: %d %q, want %d as text", tc.method, base, tc.path, w.Code, w.Header().Get("Content-Type"), tc.status)
			}
		}
	}
}
