package handlers

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/go-chi/chi/v5"
)

// ErrInvalidQueryParam is returned by the query-parsing helpers when a
// value is present but malformed. Callers map it to a 400 with the
// formatted error string as the body.
var ErrInvalidQueryParam = errors.New("invalid query param")

// parseFilter reads min_count and min_bytes from q. Missing keys are
// zero. Returns ErrInvalidQueryParam-wrapped error naming the offending
// key on invalid input; callers map this to a 400.
func parseFilter(q url.Values) (indexread.Filter, error) {
	var f indexread.Filter
	if v := q.Get("min_count"); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return f, fmt.Errorf("%w: min_count", ErrInvalidQueryParam)
		}
		f.MinCount = n
	}
	if v := q.Get("min_bytes"); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return f, fmt.Errorf("%w: min_bytes", ErrInvalidQueryParam)
		}
		f.MinBytes = n
	}

	return f, nil
}

// maxFormBodyBytes caps the form-encoded toggle bodies (pinned,
// auto_load, retention): a few short fields fit easily in 4 KiB.
const maxFormBodyBytes = 4 * 1024

// The level pages' query parameters: Compare's baseline and compared
// run and its filter, and the mark that the prefix is escaped (see
// levelQuery.levelForm).
const (
	paramInventoryID   = "inventory_id"
	paramFrom          = "from"
	paramTo            = "to"
	paramShowUnchanged = "show_unchanged"
	paramEscaped       = "escaped"
)

// typedPrefix is the prefix a level page's request asks for, as typed.
func typedPrefix(q url.Values) string {
	prefix := q.Get("prefix")
	if q.Get(paramEscaped) == trueLiteral {
		return humanfmt.UnescapeKey(prefix)
	}

	return prefix
}

// pathParam returns the route parameter key, decoded. Chi matches on
// the escaped path when a request's escaping differs from the default
// one, as a run ID's slashes sent as %2F do, and its parameters are
// then still escaped.
func pathParam(r *http.Request, key string) string {
	v := chi.URLParam(r, key)
	if r.URL.RawPath == "" {
		return v
	}
	decoded, err := url.PathUnescape(v)
	if err != nil {
		// Unreachable: RawPath passed url.Parse, so its escapes are valid.
		return v
	}

	return decoded
}

// bodyTooLarge reports whether a decode or ParseForm error came from
// an http.MaxBytesReader limit, which callers answer with 413.
func bodyTooLarge(err error) bool {
	var mbe *http.MaxBytesError

	return errors.As(err, &mbe)
}

// parsePositiveInt reads key from q as an int >= 1. Returns (def, nil)
// when the key is absent. Returns an ErrInvalidQueryParam-wrapped error
// when the value is present but malformed or below 1.
func parsePositiveInt(q url.Values, key string, def int) (int, error) {
	v := q.Get(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%w: %s", ErrInvalidQueryParam, key)
	}

	return n, nil
}

// parseNonNegativeInt reads key from q as an int >= 0. Returns (def,
// nil) when the key is absent and an ErrInvalidQueryParam-wrapped error
// when the value is present but malformed or negative.
func parseNonNegativeInt(q url.Values, key string, def int) (int, error) {
	v := q.Get(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%w: %s", ErrInvalidQueryParam, key)
	}

	return n, nil
}

// parseCompareOpts parses the shared compare query string for both
// ComparePage and CompareLevelAPI.
func parseCompareOpts(q url.Values) compareViewOptions {
	pageParams := inventory.NormalizePage(q.Get("page"), q.Get("page_size"))
	sortParams := inventory.NormalizeCompareSort(q.Get("sort"), q.Get("dir"))

	return compareViewOptions{
		from:          inventory.ID(q.Get(paramFrom)),
		to:            inventory.ID(q.Get(paramTo)),
		prefix:        typedPrefix(q),
		hideUnchanged: q.Get(paramShowUnchanged) != trueLiteral,
		page:          pageParams.Page,
		pageSize:      pageParams.Size,
		sortBy:        sortParams.Col,
		dir:           sortParams.Dir,
	}
}
