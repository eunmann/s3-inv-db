package handlers_test

import (
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/handlers"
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
		if strings.HasPrefix(v, "/") && v != testBase && !strings.HasPrefix(v, testBase+"/") {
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
	h := newOverviewHandlersAt(t, testBase, []handlers.Option{handlers.WithAutoLoad(true)})
	building := runID(overviewRuns[2])
	if err := h.ManagerForTest().Register(t.Context(), building, "inv", "s3://dst/manifest.json"); err != nil {
		t.Fatal(err)
	}
	job := jobs.Job{ID: "job-building", InventoryID: building, Kind: jobs.KindBuild, State: jobs.StateRunning, Stage: "downloading", StartedAt: time.Now()}
	if err := h.JobStoreForTest().Upsert(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	from, to := url.QueryEscape(string(runID(overviewRuns[4]))), url.QueryEscape(string(runID(overviewRuns[1])))

	type request struct {
		handler http.HandlerFunc
		target  string
		params  []string
		htmx    bool
	}
	pages := []request{
		{h.Dashboard, "/", nil, false},
		{h.InventoriesPage, "/inventories", nil, false},
		{h.BrowsePage, "/browse", nil, false},
		{h.BrowsePage, "/browse?inventory_id=" + to, nil, false},
		{h.BrowsePage, "/browse?inventory_id=" + to + "&prefix=a%2F", nil, true},
		{h.ComparePage, "/compare", nil, false},
		{h.ComparePage, "/compare?from=" + from + "&to=" + to, nil, false},
		{h.ComparePage, "/compare?from=" + from + "&to=" + to + "&prefix=a%2F&page_size=10", nil, true},
		{h.HelpPage, "/help", nil, false},
		{h.NotificationsPartial, "/partials/notifications", nil, true},
		{h.RunDrawerClose, "/partials/drawer-close", nil, true},
	}
	requests := make([]request, 0, len(pages)+2*len(overviewRuns))
	requests = append(requests, pages...)
	for _, run := range overviewRuns {
		params := []string{"src", "src", "id", "inv", "run", run}
		requests = append(requests,
			request{h.DiscoveredRowPartial, "/partials/discovered/src/inv/" + run, params, true},
			request{h.RunDrawer, "/partials/drawer/src/inv/" + run, params, true})
	}

	for _, rq := range requests {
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

// TestBasePath_RedirectsAndHeaders: the script-free auto-load form
// lands on the inventories page, and the drawer's history entries name
// it, under the base path.
func TestBasePath_RedirectsAndHeaders(t *testing.T) {
	h := newOverviewHandlersAt(t, testBase, nil)

	form := url.Values{"auto_load": {"on"}}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, testBase+"/api/configurations/src/inv/auto-load", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "text/html")
	w := httptest.NewRecorder()
	h.SetAutoLoadConfigAPI(w, chiCtxWithParams(req, "src", "src", "name", "inv"))
	if w.Code != http.StatusSeeOther || w.Header().Get("Location") != testBase+"/inventories" {
		t.Errorf("form submit: %d to %q, want 303 to %s/inventories", w.Code, w.Header().Get("Location"), testBase)
	}

	run := overviewRuns[1]
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, testBase+"/partials/drawer/src/inv/"+run, http.NoBody)
	w = httptest.NewRecorder()
	h.RunDrawer(w, chiCtxWithParams(req, "src", "src", "id", "inv", "run", run))
	if got, want := w.Header().Get("HX-Push-Url"), testBase+"/inventories#run=src/inv/"+run; got != want {
		t.Errorf("HX-Push-Url = %q, want %q", got, want)
	}

	w = httptest.NewRecorder()
	h.RunDrawerClose(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, testBase+"/partials/drawer-close", http.NoBody))
	if got := w.Header().Get("HX-Replace-Url"); got != testBase+"/inventories" {
		t.Errorf("HX-Replace-Url = %q", got)
	}
}
