package handlers

import (
	"errors"
	"net/http"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/rs/zerolog"
)

// errPrefixNotFound is returned by buildStatsResponse and other index
// query helpers when a requested prefix isn't in the index. It maps to
// 404 like a regular not-found.
var errPrefixNotFound = errors.New("prefix not found")

// managerErrorResponse is the HTTP status / client message pair returned
// by managerErrorStatus. Named so callers don't have to remember the
// positional convention.
type managerErrorResponse struct {
	Message string
	Status  int
}

// managerErrorStatus maps a Manager / index-query error to the HTTP
// status code and client-visible message that handlers should return.
// Unknown errors collapse to 500 + a generic message so internal error
// strings (S3 SDK codes, file paths) don't leak to clients.
//
// JSON handlers wrap the result via WriteJSONError; partial (HTML)
// handlers use http.Error. Centralising the mapping keeps the JSON and
// HTML twins in lock-step: fixing a status code here updates both.
func managerErrorStatus(err error) managerErrorResponse {
	switch {
	case errors.Is(err, inventory.ErrNotFound):
		return managerErrorResponse{Status: http.StatusNotFound, Message: "inventory not found"}
	case errors.Is(err, errPrefixNotFound):
		return managerErrorResponse{Status: http.StatusNotFound, Message: "prefix not found"}
	case errors.Is(err, inventory.ErrNotLoaded):
		return managerErrorResponse{Status: http.StatusConflict, Message: "inventory not loaded"}
	case errors.Is(err, inventory.ErrInvalidState):
		// The InvalidState message is ours ("cannot load from state X")
		// — useful diagnostic and contains no internal infrastructure detail.
		return managerErrorResponse{Status: http.StatusConflict, Message: err.Error()}
	}

	return managerErrorResponse{Status: http.StatusInternalServerError, Message: "operation failed"}
}

// errorWriter answers a request with an error status and message:
// WriteJSONError for the /api routes, textError for the /partials/*
// ones, whose plain-text body htmx's error toast shows as is.
type errorWriter func(w http.ResponseWriter, status int, message string)

func textError(w http.ResponseWriter, status int, message string) {
	http.Error(w, message, status)
}

// respondManagerError answers the manager-error set through write,
// logging the 5xx ones.
func respondManagerError(w http.ResponseWriter, r *http.Request, err error, op string, write errorWriter) {
	resp := managerErrorStatus(err)
	if resp.Status >= http.StatusInternalServerError {
		zerolog.Ctx(r.Context()).Error().Err(err).Str("op", op).Msg("manager error")
	}
	write(w, resp.Status, resp.Message)
}

// respondFindError answers a failed discovery lookup for target through
// write. A name outside the AWS charsets (400) or a missing run (404)
// is the client's request, logged at Debug; anything else is an S3
// failure, answered 502 with upstreamMsg and logged at Error.
func respondFindError(w http.ResponseWriter, r *http.Request, err error, target, upstreamMsg string, write errorWriter) {
	logger := zerolog.Ctx(r.Context())
	switch {
	case errors.Is(err, inventory.ErrInvalidName):
		logger.Debug().Err(err).Str("inv", target).Msg("find discovered inventory")
		write(w, http.StatusBadRequest, "invalid source or inventory name")
	case errors.Is(err, inventory.ErrRunNotFound):
		logger.Debug().Err(err).Str("inv", target).Msg("find discovered inventory")
		write(w, http.StatusNotFound, "inventory run not found")
	default:
		logger.Error().Err(err).Str("inv", target).Msg("find discovered inventory")
		write(w, http.StatusBadGateway, upstreamMsg)
	}
}
