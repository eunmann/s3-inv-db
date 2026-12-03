// Package handlers provides HTTP handlers for the S3 inventory server.
package handlers

import (
	"encoding/json"
	"net/http"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/rs/zerolog/log"
)

// WriteJSON writes data as a JSON response with the given status code.
// The response headers have already been committed by the time the
// encoder runs, so a write failure (typically a dropped client
// connection) can't be propagated — it's logged at debug level so it
// doesn't fill server logs but stays diagnosable.
func WriteJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Debug().Err(err).Int("status", status).Msg("write JSON response")
	}
}

// WriteJSONError writes a JSON error response: a client.ErrorResponse.
func WriteJSONError(w http.ResponseWriter, status int, message string) {
	WriteJSON(w, status, client.ErrorResponse{Error: message})
}
