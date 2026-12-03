package client

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
)

// Sentinels an *Error matches with errors.Is, by its status code.
var (
	// ErrNotFound is 404: no such inventory, prefix, job or route.
	ErrNotFound = errors.New("not found")
	// ErrConflict is 409: the inventory is not loaded, or not in a state
	// the action applies to, or the config file manages the setting.
	ErrConflict = errors.New("conflict")
	// ErrTooLarge is 413: the request body is over the server's limit.
	ErrTooLarge = errors.New("request too large")
	// ErrTooManyRequests is 429.
	ErrTooManyRequests = errors.New("too many requests")
	// ErrUnavailable is 503: the server has no S3 or index source
	// configured for a route that needs one.
	ErrUnavailable = errors.New("unavailable")
)

// ErrorResponse is the JSON body of a JSON route's non-2xx answer.
type ErrorResponse struct {
	Error string `json:"error"`
}

// Error is a non-2xx answer from the server.
type Error struct {
	Method string
	// Path is the request path below the base URL, escaped.
	Path string
	// Message is the server's error message: ErrorResponse.Error from a
	// JSON route, else the plain-text body.
	Message    string
	StatusCode int
}

func (e *Error) Error() string {
	return fmt.Sprintf("client: %s %s: %d %s: %s", e.Method, e.Path, e.StatusCode, http.StatusText(e.StatusCode), e.Message)
}

// Is reports whether target is the sentinel for e's status code.
func (e *Error) Is(target error) bool {
	switch target {
	case ErrNotFound:
		return e.StatusCode == http.StatusNotFound
	case ErrConflict:
		return e.StatusCode == http.StatusConflict
	case ErrTooLarge:
		return e.StatusCode == http.StatusRequestEntityTooLarge
	case ErrTooManyRequests:
		return e.StatusCode == http.StatusTooManyRequests
	case ErrUnavailable:
		return e.StatusCode == http.StatusServiceUnavailable
	}

	return false
}

// newError reads resp's message: the JSON routes answer an
// ErrorResponse, while job actions, middleware and the router answer
// plain text.
func newError(method, path string, resp *http.Response) *Error {
	e := &Error{Method: method, Path: path, StatusCode: resp.StatusCode}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	if err != nil {
		e.Message = "read error body: " + err.Error()

		return e
	}
	if mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type")); mediaType == contentTypeJSON {
		var er ErrorResponse
		if json.Unmarshal(body, &er) == nil && er.Error != "" {
			e.Message = er.Error

			return e
		}
	}
	e.Message = strings.TrimSpace(string(body))

	return e
}
