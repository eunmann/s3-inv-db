package templates_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/PuerkitoBio/goquery"
	"github.com/eunmann/s3-inv-db/internal/templates"
)

func TestParseBasePath_Accepts(t *testing.T) {
	for _, s := range []string{"", "/a", "/admin/inventory", "/v1.2/s3-inv_db~x", "/A/B/C"} {
		got, err := templates.ParseBasePath(s)
		if err != nil {
			t.Errorf("ParseBasePath(%q): %v", s, err)
		}
		if string(got) != s {
			t.Errorf("ParseBasePath(%q) = %q", s, got)
		}
	}
}

func TestParseBasePath_Rejects(t *testing.T) {
	for _, s := range []string{
		"/", "admin", "admin/inventory", "/admin/", "//admin", "/admin//inventory",
		"/admin/./x", "/admin/..", "/admin inventory", "/admin?x=1", "/admin#x", "/admin%2f", "/ä", `/a"b`, "/a'b", "/a<b",
	} {
		if _, err := templates.ParseBasePath(s); !errors.Is(err, templates.ErrInvalidBasePath) {
			t.Errorf("ParseBasePath(%q) = %v, want ErrInvalidBasePath", s, err)
		}
	}
}

func TestBasePath_Links(t *testing.T) {
	base := templates.BasePath("/admin/inventory")
	for _, tc := range []struct{ got, want string }{
		{base.Path("/"), "/admin/inventory/"},
		{base.Path("/browse"), "/admin/inventory/browse"},
		{base.BrowseLink("s/i/r", "a/", "7"), "/admin/inventory/browse?inventory_id=s%2Fi%2Fr&page_size=7&prefix=a%2F"},
		{base.CompareLink("s/i/1", "s/i/2", "", "", true), "/admin/inventory/compare?from=s%2Fi%2F1&show_unchanged=true&to=s%2Fi%2F2"},
		{templates.BasePath("").Path("/"), "/"},
	} {
		if tc.got != tc.want {
			t.Errorf("got %q, want %q", tc.got, tc.want)
		}
	}
}

// TestLayout_UnderBasePath: a renderer with a base path links its
// assets, navigation and live regions under it, and writes the base
// path where scripts read it.
func TestLayout_UnderBasePath(t *testing.T) {
	renderer, err := templates.New(templates.WithBasePath("/admin/inventory"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var buf bytes.Buffer
	if err := renderer.Render(&buf, "dashboard.html", map[string]any{"Title": "Dashboard"}); err != nil {
		t.Fatalf("Render: %v", err)
	}
	doc, err := goquery.NewDocumentFromReader(&buf)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got := doc.Find(`meta[name="base-path"]`).AttrOr("content", "missing"); got != "/admin/inventory" {
		t.Errorf("base-path meta = %q", got)
	}
	want := "/admin/inventory/static/live.js?v=" + templates.AssetVersion("live.js")
	if got := doc.Find(`script[src*="live.js"]`).AttrOr("src", ""); got != want {
		t.Errorf("live.js src = %q, want %q", got, want)
	}
	var nav []string
	doc.Find(`nav[aria-label="Primary"] a`).Each(func(_ int, s *goquery.Selection) { nav = append(nav, s.AttrOr("href", "")) })
	if got := strings.Join(nav, " "); !strings.HasPrefix(got, "/admin/inventory/ /admin/inventory/ /admin/inventory/inventories /admin/inventory/browse /admin/inventory/compare /admin/inventory/help") {
		t.Errorf("nav hrefs %q", got)
	}
	if got := doc.Find("#notifications-banner").AttrOr("hx-get", ""); got != "/admin/inventory/partials/notifications" {
		t.Errorf("notifications hx-get %q", got)
	}
}

// urlAttr is an attribute that holds a URL, written as a literal path.
var urlAttr = regexp.MustCompile(`\s(href|src|action|hx-[a-z-]+)="/`)

// scriptPath is a string literal holding a path in a script; base is
// the base path scripts read from the layout's meta tag.
var scriptPath = regexp.MustCompile(`(base\s*\+\s*)?['"](/[A-Za-z][^'"]*)['"]`)

var inlineScript = regexp.MustCompile(`(?s)<script>(.*?)</script>`)

// TestTemplates_NoRootRelativeURLs reads every template and script:
// each URL attribute is built with {{path}} (or comes from Go, built
// under the base path there), and each path a script builds starts
// with base, so every branch of every template stays under the base
// path, including those no rendering test reaches.
func TestTemplates_NoRootRelativeURLs(t *testing.T) {
	pages, err := filepath.Glob("templates/*.html")
	if err != nil {
		t.Fatal(err)
	}
	partials, err := filepath.Glob("templates/partials/*.html")
	if err != nil {
		t.Fatal(err)
	}
	pages = append(pages, partials...)
	if len(pages) < 10 {
		t.Fatalf("found only %d templates", len(pages))
	}
	for _, f := range pages {
		src := readFile(t, f)
		for i, line := range strings.Split(src, "\n") {
			if urlAttr.MatchString(line) {
				t.Errorf("%s:%d: literal root-relative URL; write {{path \"/…\"}}: %s", f, i+1, strings.TrimSpace(line))
			}
		}
		for _, m := range inlineScript.FindAllStringSubmatch(src, -1) {
			checkScriptPaths(t, f, m[1])
		}
	}
	for _, f := range []string{"scripts/live.js", "scripts/help.js"} {
		checkScriptPaths(t, f, readFile(t, f))
	}
}

func checkScriptPaths(t *testing.T, file, script string) {
	t.Helper()
	for _, m := range scriptPath.FindAllStringSubmatch(script, -1) {
		if m[1] == "" {
			t.Errorf("%s: script path %q isn't built from base", file, m[2])
		}
	}
}

func readFile(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}

	return string(b)
}
