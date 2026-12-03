package templates

import (
	"errors"
	"fmt"
	"strings"
)

// ErrInvalidBasePath is returned by ParseBasePath for a value the
// server can't be served under.
var ErrInvalidBasePath = errors.New("invalid base path")

// BasePath is the URL path prefix the UI and API are served under, such
// as "/admin/inventory" behind a reverse proxy; "" serves them at the
// root. Every URL a page, script, redirect or htmx header carries is
// built from it.
type BasePath string

// ParseBasePath checks s: "" or "/" followed by one or more segments of
// letters, digits, '-', '.', '_' and '~' joined by '/', with no trailing
// '/'. The characters are the ones a URL path carries unescaped, so the
// prefix reads the same in an href, a script and a Location header.
func ParseBasePath(s string) (BasePath, error) {
	if s == "" {
		return "", nil
	}
	if !strings.HasPrefix(s, "/") || strings.HasSuffix(s, "/") {
		return "", fmt.Errorf("%w %q: must start with \"/\" and not end with \"/\", like \"/admin/inventory\"", ErrInvalidBasePath, s)
	}
	for seg := range strings.SplitSeq(s[1:], "/") {
		if !validSegment(seg) {
			return "", fmt.Errorf("%w %q: segment %q must be letters, digits, '-', '.', '_' or '~', and not empty, \".\" or \"..\"", ErrInvalidBasePath, s, seg)
		}
	}

	return BasePath(s), nil
}

func validSegment(seg string) bool {
	if seg == "" || seg == "." || seg == ".." {
		return false
	}
	for i := range len(seg) {
		c := seg[i]
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			c == '-' || c == '.' || c == '_' || c == '~'
		if !ok {
			return false
		}
	}

	return true
}

// Path is the URL of app path p ("/browse", "/") under the base path.
func (b BasePath) Path(p string) string { return string(b) + p }
