// Package client calls an s3-inv-db server's JSON API. It owns the
// API's request and response types: the server encodes these same
// types, and the two are released together under one version.
//
// The package imports only the standard library, so depending on it
// adds nothing else to a caller's build.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// DefaultUserAgent is the User-Agent a Client sends unless
// WithUserAgent sets another.
const DefaultUserAgent = "s3-inv-db-client"

// ErrInvalidBaseURL is returned by New for a base URL it can't call:
// not absolute http or https, or carrying a query or fragment.
var ErrInvalidBaseURL = errors.New("invalid base URL")

// maxErrorBodyBytes bounds how much of an error response is read for
// its message.
const maxErrorBodyBytes = 64 << 10

const (
	contentTypeJSON = "application/json"
	contentTypeForm = "application/x-www-form-urlencoded"
)

// Client calls one server. It is safe for concurrent use.
type Client struct {
	httpClient *http.Client
	header     http.Header
	baseURL    string
	strict     bool
}

// Option configures a Client.
type Option func(*Client)

// WithHTTPClient sets the http.Client requests go through, for its
// transport and timeout. The default is http.DefaultClient, which has
// no timeout: bound each call with its context instead.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) { c.httpClient = hc }
}

// WithUserAgent sets the User-Agent header of every request.
func WithUserAgent(ua string) Option {
	return func(c *Client) { c.header.Set("User-Agent", ua) }
}

// WithHeader adds a header to every request, such as the
// Authorization a reverse proxy in front of the server requires.
func WithHeader(key, value string) Option {
	return func(c *Client) { c.header.Add(key, value) }
}

// WithStrictDecoding makes a response that carries a field the
// response type does not have an error. Tests that pin a client to the
// server of the same release use it to catch drift; callers talking to
// a server of another release should leave it off.
func WithStrictDecoding() Option {
	return func(c *Client) { c.strict = true }
}

// New returns a Client for the server at baseURL, the URL its routes
// are under, including any base_path: "http://host:8080" or
// "https://portal.example/admin/inventory".
func New(baseURL string, opts ...Option) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("client: %w: %w", ErrInvalidBaseURL, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return nil, fmt.Errorf("client: %w: %q is not an http or https URL with a host and no user info", ErrInvalidBaseURL, baseURL)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, fmt.Errorf("client: %w: %q has a query or fragment", ErrInvalidBaseURL, baseURL)
	}
	c := &Client{
		httpClient: http.DefaultClient,
		header:     http.Header{"User-Agent": {DefaultUserAgent}},
		baseURL:    strings.TrimSuffix(u.String(), "/"),
	}
	for _, opt := range opts {
		opt(c)
	}

	return c, nil
}

// request is one API call: path is escaped, the body is in as JSON or
// form when either is set, and out, when set, receives the decoded
// response.
type request struct {
	query  url.Values
	form   url.Values
	in     any
	out    any
	method string
	path   string
}

func (c *Client) do(ctx context.Context, r request) error {
	req, err := c.newRequest(ctx, r)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("client: %s %s: %w", r.method, r.path, err)
	}
	// Read to EOF before closing, or the transport drops the connection
	// instead of reusing it.
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return newError(r.method, r.path, resp)
	}
	if r.out == nil {
		return nil
	}
	dec := json.NewDecoder(resp.Body)
	if c.strict {
		dec.DisallowUnknownFields()
	}
	if err := dec.Decode(r.out); err != nil {
		return fmt.Errorf("client: %s %s: decode response: %w", r.method, r.path, err)
	}

	return nil
}

func (c *Client) newRequest(ctx context.Context, r request) (*http.Request, error) {
	target := c.baseURL + r.path
	if len(r.query) > 0 {
		target += "?" + r.query.Encode()
	}
	var body io.Reader = http.NoBody
	var contentType string
	switch {
	case r.in != nil:
		b, err := json.Marshal(r.in)
		if err != nil {
			return nil, fmt.Errorf("client: %s %s: encode body: %w", r.method, r.path, err)
		}
		body, contentType = bytes.NewReader(b), contentTypeJSON
	case r.form != nil:
		body, contentType = strings.NewReader(r.form.Encode()), contentTypeForm
	}
	req, err := http.NewRequestWithContext(ctx, r.method, target, body)
	if err != nil {
		return nil, fmt.Errorf("client: %s %s: %w", r.method, r.path, err)
	}
	for k, vs := range c.header {
		req.Header[k] = append([]string(nil), vs...)
	}
	req.Header.Set("Accept", contentTypeJSON)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}

	return req, nil
}

// segment escapes s as one path segment, slashes included, so a run ID
// such as "src/inv/2026-10-24T01-00Z" stays one route parameter.
func segment(s string) string { return url.PathEscape(s) }
