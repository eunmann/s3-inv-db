package handlers_test

import (
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
)

const testBase = "/admin/inventory"

// attrValue is a double-quoted attribute, the form html/template writes.
var attrValue = regexp.MustCompile(`\s([a-zA-Z][a-zA-Z0-9_:.-]*)="([^"]*)"`)

// scriptPath is a path a script builds; scripts prefix it with base,
// read from the layout's base-path meta tag.
var (
	scriptBlock = regexp.MustCompile(`(?s)<script[^>]*>(.*?)</script>`)
	scriptPath  = regexp.MustCompile(`(base\s*\+\s*)?['"](/[A-Za-z][^'"]*)['"]`)
)

// assertUnderBase fails for every root-relative path in body, an
// attribute or a path a script builds, that isn't under testBase.
func assertUnderBase(t *testing.T, name, body string) {
	t.Helper()
	for _, m := range attrValue.FindAllStringSubmatch(body, -1) {
		v := html.UnescapeString(m[2])
		if strings.HasPrefix(v, "/") && m[1] != "data-u" && v != testBase && !strings.HasPrefix(v, testBase+"/") {
			t.Errorf("%s: %s=%q is outside %s", name, m[1], v, testBase)
		}
	}
	for _, s := range scriptBlock.FindAllStringSubmatch(body, -1) {
		for _, m := range scriptPath.FindAllStringSubmatch(s[1], -1) {
			if m[1] == "" {
				t.Errorf("%s: script path %q isn't built from base", name, m[2])
			}
		}
	}
}

// TestBasePath_EveryPageAndPartial renders every page and partial
// served under a base path, from data that reaches each kind of row
// (loaded, building, failed, not loaded), and finds no path outside
// it: not in a link, a form, an htmx attribute, a script, a redirect or
// an htmx header.
func TestBasePath_EveryPageAndPartial(t *testing.T) {
	h := newOverviewHandlersAt(t, testBase, []handlers.Option{handlers.WithAutoLoad(true), handlers.WithPolicies(inventory.Policies{Default: inventory.Policy{AutoLoad: true}})})
	building := runID(overviewRuns[2])
	if err := h.ManagerForTest().Register(t.Context(), building, "inv", "s3://dst/manifest.json"); err != nil {
		t.Fatal(err)
	}
	holdJob(t, h, building, jobs.Update{Stage: "downloading"})
	from, to := url.QueryEscape(string(runID(overviewRuns[4]))), url.QueryEscape(string(runID(overviewRuns[1])))

	type request struct {
		handler http.HandlerFunc
		target  string
		params  []string
		htmx    bool
	}
	runs := []string{"src", "src", "name", "inv"}
	requests := []request{
		{h.Overview, "/", nil, false},
		{h.Overview, "/", nil, true},
		{h.RunsPage, "/runs/src/inv", runs, false},
		{h.RunsPage, "/runs/src/inv?all=1", runs, true},
		{h.BrowsePage, "/browse", nil, false},
		{h.BrowsePage, "/browse?inventory=src%2Finv&run=2026-10-26T03-00Z&page_size=1", nil, false},
		{h.BrowsePage, "/browse?inventory=src%2Finv&prefix=a%2F", nil, true},
		{h.BrowsePage, "/browse?inventory=src%2Finv&prefix=zz", nil, true},
		{h.BrowsePage, "/browse?inventory=src%2Fother", nil, false},
		{h.BrowseNotePartial, "/partials/browse/note/src/inv?shown=2026-10-26T03-00Z&since=2026-10-23T03-00Z&latest=true", runs, true},
		{h.BrowseNotePartial, "/partials/browse/note/src/inv?shown=2026-10-25T03-00Z", runs, true},
		{h.ComparePage, "/compare", nil, false},
		{h.ComparePage, "/compare?from=" + from + "&to=" + to, nil, false},
		{h.ComparePage, "/compare?from=" + from + "&to=" + to + "&prefix=a%2F&page_size=10", nil, true},
		{h.AboutPage, "/about", nil, false},
	}
	logs := make([]request, len(overviewRuns))
	for i, run := range overviewRuns {
		logs[i] = request{h.RunsPage, "/runs/src/inv?log=" + run, runs, true}
	}

	for _, rq := range slices.Concat(requests, logs) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, rq.target, http.NoBody)
		if rq.htmx {
			req.Header.Set("HX-Request", "true")
		}
		if rq.params != nil {
			req = chiCtxWithParams(req, rq.params...)
		}
		w := httptest.NewRecorder()
		rq.handler(w, req)
		if w.Code != http.StatusOK {
			t.Errorf("%s: status %d: %s", rq.target, w.Code, w.Body.String())

			continue
		}
		assertUnderBase(t, rq.target, w.Body.String())
		for _, hdr := range []string{"Location", "HX-Push-Url", "HX-Replace-Url", "HX-Redirect", "HX-Location"} {
			if v := w.Header().Get(hdr); v != "" && !strings.HasPrefix(v, testBase+"/") {
				t.Errorf("%s: %s %q is outside %s", rq.target, hdr, v, testBase)
			}
		}
	}
}
