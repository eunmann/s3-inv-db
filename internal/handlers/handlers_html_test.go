package handlers_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/PuerkitoBio/goquery"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
)

// testFixture provides a test environment for HTML handler tests.
type testFixture struct {
	h   *handlers.Handlers
	mgr *inventory.Catalog
}

func newTestFixture(t *testing.T) *testFixture {
	t.Helper()
	mgr := inventory.NewCatalog(nil)
	h := newWiredHandlers(t, mgr)

	return &testFixture{h: h, mgr: mgr}
}

func (f *testFixture) registerInventory(t *testing.T, id inventory.ID, name, path string) {
	t.Helper()
	if err := f.mgr.Register(t.Context(), id, name, path); err != nil {
		t.Fatalf("register: %v", err)
	}
}

// parseHTML creates a goquery document from response body.
func parseHTML(t *testing.T, body string) *goquery.Document {
	t.Helper()
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(body))
	if err != nil {
		t.Fatalf("parse HTML: %v", err)
	}

	return doc
}

// parseHTMLFragment creates a goquery document from an HTML fragment.
// Wraps tr elements in table/tbody for proper parsing.
func parseHTMLFragment(t *testing.T, body string) *goquery.Document {
	t.Helper()
	// Wrap in minimal HTML structure to help parser
	wrapped := body
	if strings.HasPrefix(strings.TrimSpace(body), "<tr") {
		wrapped = "<table><tbody>" + body + "</tbody></table>"
	}
	doc, err := goquery.NewDocumentFromReader(strings.NewReader(wrapped))
	if err != nil {
		t.Fatalf("parse HTML fragment: %v", err)
	}

	return doc
}

// visibleText is sel's text as a wide screen shows it: without what is
// for screen readers or narrow screens only.
func visibleText(sel *goquery.Selection) string {
	c := sel.Clone()
	c.Find(`.sr-only, .sm\:hidden, .md\:hidden`).Remove()

	return c.Text()
}

// Browse-level partial tests. /browse content-negotiates on the
// HX-Request header — these tests pin the htmx-partial path.

func newHXRequest(tb testing.TB, method, target string) *http.Request {
	tb.Helper()
	req := httptest.NewRequestWithContext(tb.Context(), method, target, http.NoBody)
	req.Header.Set("HX-Request", "true")

	return req
}

// A level of a run that isn't loaded can't be swapped in: the page says
// so in place of the level.
func TestBrowsePage_PartialOfARunNotLoaded(t *testing.T) {
	f := newTestFixture(t)
	f.registerInventory(t, "src/inv/2026-01-01T00-00Z", "Test", "/path")
	for _, target := range []string{"/browse?prefix=data/", "/browse?inventory=src/other", "/browse?inventory=src/inv&run=2026-01-01T00-00Z"} {
		w := httptest.NewRecorder()
		f.h.BrowsePage(w, newHXRequest(t, http.MethodGet, target))
		if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "no longer loaded") {
			t.Errorf("%s: status %d, body %q; want 409 and why", target, w.Code, w.Body)
		}
	}
}

func TestBrowsePage_FullPageWithoutHXRequest(t *testing.T) {
	f := newTestFixture(t)
	// A plain GET (no HX-Request header) must return the full page,
	// not a bare partial — that's the whole point of content
	// negotiation. We just check the response includes the layout
	// shell (the <title> tag).
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/browse", http.NoBody)
	w := httptest.NewRecorder()

	f.h.BrowsePage(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", w.Code, http.StatusOK)
	}
	if !strings.Contains(w.Body.String(), "<title>") {
		t.Errorf("response missing <title> — looks like a partial, not the full page")
	}
}

// TestBrowsePage_BoostedNavReturnsFullPage: hx-boost on <body> makes
// nav clicks send HX-Request: true; those are still page navigations
// and must get the full layout, not the partial branch's 400.
func TestBrowsePage_BoostedNavReturnsFullPage(t *testing.T) {
	f := newTestFixture(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/browse", http.NoBody)
	req.Header.Set("HX-Request", "true")
	req.Header.Set("HX-Boosted", "true")
	w := httptest.NewRecorder()

	f.h.BrowsePage(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("boosted /browse without params: status = %d, want %d", w.Code, http.StatusOK)
	}
	if !strings.Contains(w.Body.String(), "<title>") {
		t.Error("boosted /browse: response missing <title>, looks like a partial swap was returned")
	}
}

// TestBrowsePage_FormIsPlainHTML pins the design choice: the inventory
// form submits via full-page navigation, not htmx. The browser owns
// back/forward history this way, which is the only reliable way to
// keep <select> and <input> state in sync with the URL.
func TestBrowsePage_FormIsPlainHTML(t *testing.T) {
	h := newOverviewHandlers(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/browse", http.NoBody)
	w := httptest.NewRecorder()
	h.BrowsePage(w, req)

	body := w.Body.String()
	if !strings.Contains(body, `<form id="browse-form"`) {
		t.Fatal("browse-form element missing")
	}
	if !strings.Contains(body, `action="/browse"`) || !strings.Contains(body, `method="get"`) {
		t.Error("browse-form must have action=\"/browse\" method=\"get\" for native browser navigation")
	}
	// Absence of form-level htmx is the design contract — otherwise
	// the snapshot bug returns.
	start := strings.Index(body, `<form id="browse-form"`)
	if start < 0 {
		t.Fatal("could not locate <form id=\"browse-form\">")
	}
	end := strings.Index(body[start:], ">")
	if end < 0 {
		t.Fatal("unterminated <form> tag")
	}
	formAttrs := body[start : start+end]
	for _, hx := range []string{`hx-get`, `hx-post`, `hx-target`, `hx-push-url`} {
		if strings.Contains(formAttrs, hx) {
			t.Errorf("browse-form has %s — form must submit via plain HTML, not htmx", hx)
		}
	}
}

// TestBrowsePage_HistoryRestoreReturnsFullPage: HX-History-Restore-Request
// from htmx back/forward must get the full layout, not a bare partial.
func TestBrowsePage_HistoryRestoreReturnsFullPage(t *testing.T) {
	f := newTestFixture(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/browse", http.NoBody)
	req.Header.Set("HX-Request", "true")
	req.Header.Set("HX-History-Restore-Request", "true")
	w := httptest.NewRecorder()

	f.h.BrowsePage(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("history-restore /browse: status = %d, want %d", w.Code, http.StatusOK)
	}
	if !strings.Contains(w.Body.String(), "<title>") {
		t.Error("history-restore /browse: response missing <title>")
	}
}

// brokenRenderData is a struct that doesn't match any template's
// expected shape — drives ExecuteTemplate into a mid-stream error.
type brokenRenderData struct{ Foo int }

// TestRenderHTML_BufferedFailure verifies the buffered-render contract:
// when the renderer errors mid-stream, headers are not yet committed,
// so http.Error can cleanly emit 500 + text/plain instead of leaking
// partial HTML with a stale 200 + text/html.
func TestRenderHTML_BufferedFailure(t *testing.T) {
	f := newTestFixture(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody)
	w := httptest.NewRecorder()

	f.h.RenderHTMLForTest(w, req, "overview.html", "render fail", brokenRenderData{Foo: 1})

	if w.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want %d", w.Code, http.StatusInternalServerError)
	}
	ct := w.Header().Get("Content-Type")
	if !strings.HasPrefix(ct, "text/plain") {
		t.Errorf("Content-Type = %q, want text/plain prefix", ct)
	}
}

// TestRenderHTMLPartial_BufferedFailure same contract for partial renders.
func TestRenderHTMLPartial_BufferedFailure(t *testing.T) {
	f := newTestFixture(t)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody)
	w := httptest.NewRecorder()

	f.h.RenderHTMLPartialForTest(w, req, "runs.html", "render fail", brokenRenderData{Foo: 1})

	if w.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want %d", w.Code, http.StatusInternalServerError)
	}
	ct := w.Header().Get("Content-Type")
	if !strings.HasPrefix(ct, "text/plain") {
		t.Errorf("Content-Type = %q, want text/plain prefix", ct)
	}
}
