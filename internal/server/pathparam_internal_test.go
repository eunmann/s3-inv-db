package server

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// TestRoutes_CompositeIDInPath: a run's ID, whose slashes a client
// escapes into one path segment, reaches the /api/inventories/{id}
// routes as the ID itself, at the root and under a base path.
func TestRoutes_CompositeIDInPath(t *testing.T) {
	const id = "src/inv/2026-10-24T01-00Z"
	for _, base := range []string{"", testBasePath} {
		srv := newBasePathServer(t, base)
		t.Cleanup(func() { _ = srv.manager.Close() })
		if err := srv.manager.Register(t.Context(), id, "inv", indexOf(t, map[string]uint64{"a/x": 1})); err != nil {
			t.Fatal(err)
		}
		target := base + "/api/inventories/" + url.PathEscape(id)
		if w := get(t, srv.Router(), target); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"id":"`+id+`"`) {
			t.Errorf("GET %s: %d %s", target, w.Code, w.Body.String())
		}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, target+"/load", http.NoBody)
		w := httptest.NewRecorder()
		srv.Router().ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Errorf("POST %s/load: %d %s", target, w.Code, w.Body.String())
		}
	}
}
