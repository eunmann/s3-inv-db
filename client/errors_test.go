package client_test

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/eunmann/s3-inv-db/client"
)

// TestErrors_StatusSentinels: each error status matches its sentinel
// and no other, and carries the server's JSON message.
func TestErrors_StatusSentinels(t *testing.T) {
	sentinels := map[int]error{
		http.StatusNotFound:              client.ErrNotFound,
		http.StatusConflict:              client.ErrConflict,
		http.StatusRequestEntityTooLarge: client.ErrTooLarge,
		http.StatusTooManyRequests:       client.ErrTooManyRequests,
		http.StatusServiceUnavailable:    client.ErrUnavailable,
		http.StatusBadRequest:            nil,
		http.StatusInternalServerError:   nil,
	}
	for status, want := range sentinels {
		c, _ := newRecordingClient(t, status, `{"error":"inventory not loaded"}`+"\n")
		_, err := c.Inventory(t.Context(), "s/i/r")
		apiErr, ok := errors.AsType[*client.Error](err)
		if !ok {
			t.Fatalf("%d: err %v is not a *client.Error", status, err)
		}
		if apiErr.StatusCode != status || apiErr.Message != "inventory not loaded" || apiErr.Method != http.MethodGet || apiErr.Path != "/api/inventories/s%2Fi%2Fr" {
			t.Errorf("%d: %+v", status, apiErr)
		}
		for _, s := range sentinels {
			if s != nil && errors.Is(err, s) != errors.Is(s, want) {
				t.Errorf("%d: errors.Is(err, %v) = %v, want %v", status, s, errors.Is(err, s), errors.Is(s, want))
			}
		}
	}
}

// TestErrors_PlainTextBody: a route that answers plain text (job
// actions, the router's 404) gives its trimmed body as the message, as
// does JSON without an error field.
func TestErrors_PlainTextBody(t *testing.T) {
	for _, tc := range []struct{ contentType, body, want string }{
		{"text/plain; charset=utf-8", "this job is no longer running\n", "this job is no longer running"},
		{"", "404 page not found\n", "404 page not found"},
		{"application/json; charset=utf-8", `{"error":"busy"}`, "busy"},
		{"application/json", `{"message":"x"}`, `{"message":"x"}`},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", tc.contentType)
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, tc.body)
		}))
		c, err := client.New(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		err = c.CancelJob(t.Context(), "j1")
		srv.Close()
		apiErr, ok := errors.AsType[*client.Error](err)
		if !ok || apiErr.Message != tc.want || !errors.Is(err, client.ErrNotFound) {
			t.Errorf("%q %q: err %v, want message %q", tc.contentType, tc.body, err, tc.want)
		}
	}
}

func TestError_Message(t *testing.T) {
	err := &client.Error{Method: http.MethodPost, Path: "/api/inventories", StatusCode: http.StatusConflict, Message: "inventory already exists"}
	if got, want := err.Error(), "client: POST /api/inventories: 409 Conflict: inventory already exists"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}
