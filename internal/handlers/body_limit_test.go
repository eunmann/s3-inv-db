package handlers_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/handlers"
)

func TestRegisterInventoryAPI_RejectsOversizedBody(t *testing.T) {
	h := newWiredHandlers(t, nil)
	body := `{"id":"x","name":"` + strings.Repeat("a", 64*1024) + `","path":"/p"}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.RegisterInventoryAPI(w, req)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("status = %d, want 413; body=%s", w.Code, w.Body.String())
	}
}

func batchBody(t *testing.T, prefixes []string) string {
	t.Helper()
	b, err := json.Marshal(client.BatchStatsRequest{Prefixes: prefixes})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	return string(b)
}

func postBatch(t *testing.T, h *handlers.Handlers, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/inventories/loaded/stats:batch", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req = withURLParam(req, "id", "loaded")
	w := httptest.NewRecorder()
	h.PostBatchStatsAPI(w, req)

	return w
}

func TestPostBatchStatsAPI_OversizedBody_413(t *testing.T) {
	h := buildLoadedTestHandlers(t, handlers.WithQueryBatchMax(2))
	huge := strings.Repeat("k", 32*1024)
	w := postBatch(t, h, batchBody(t, []string{huge, huge, huge}))
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("status = %d, want 413; body=%s", w.Code, w.Body.String())
	}
}

func TestPostBatchStatsAPI_MaxLengthKeysAtCapFit(t *testing.T) {
	h := buildLoadedTestHandlers(t, handlers.WithQueryBatchMax(2))
	// S3 keys are at most 1024 bytes; control characters JSON-escape to
	// six bytes each, the worst case the body limit has to admit.
	key := strings.Repeat("\x01", 1024)
	w := postBatch(t, h, batchBody(t, []string{key, key}))
	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
}
