package templates_test

import (
	"net/url"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/templates"
)

var adversarialValues = []string{
	"",
	"plain/prefix/",
	`<script>alert("x")</script>`,
	`a&b<c>d"e\f`,
	"tab\tnl\nret\rbs\bff\f",
	"\x00\x01\x1f\x7f",
	"bad\xffutf8",
	"trunc\xc3",
	"surrogate\xed\xa0\x80",
	"sep para ",
	"emoji 🌍 ünïcode",
	"a b#c?d/e%f+g=h&i",
	"src/inv/2026-01-01T00-00Z",
}

func TestRowLinksMatchGeneralEncoders(t *testing.T) {
	for _, a := range adversarialValues {
		for _, b := range adversarialValues {
			checkRowLinks(t, a, b, a+b)
		}
	}
}

// checkRowLinks checks BrowseLink and CompareLink against url.Values.
func checkRowLinks(t *testing.T, id, other, prefix string) {
	t.Helper()
	for _, size := range []string{"", "7"} {
		browse := queryURL("/browse", map[string]string{"inventory": id, "run": other, "since": prefix, "prefix": prefix, "page_size": size})
		view := templates.BrowseView{Inventory: id, Run: other, Since: prefix, PageSize: size}
		if got := templates.BasePath("").BrowseLink(view, prefix); got != browse {
			t.Fatalf("BrowseLink(%+v, %q)\n got %q\nwant %q", view, prefix, got, browse)
		}
		for _, show := range []bool{false, true} {
			params := map[string]string{"from": id, "to": other, "prefix": prefix, "page_size": size}
			if show {
				params["show_unchanged"] = "true"
			}
			want := queryURL("/compare", params)
			if got := templates.BasePath("").CompareLink(id, other, prefix, size, show); got != want {
				t.Fatalf("CompareLink(%q, %q, %q, %q, %v)\n got %q\nwant %q", id, other, prefix, size, show, got, want)
			}
		}
	}
}

// queryURL is path with the url.Values query of params' non-empty
// values.
func queryURL(path string, params map[string]string) string {
	q := url.Values{}
	for k, v := range params {
		if v != "" {
			q.Set(k, v)
		}
	}
	if len(q) == 0 {
		return path
	}

	return path + "?" + q.Encode()
}

func FuzzRowLinksMatchGeneral(f *testing.F) {
	for _, v := range adversarialValues {
		f.Add(v, v, "prefix")
	}
	f.Fuzz(checkRowLinks)
}
