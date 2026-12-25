//go:build browser

package server

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
)

const (
	runOld inventory.ID = "src/inv/2026-10-22T03-00Z"
	runMid inventory.ID = "src/inv/2026-10-23T03-00Z"
	runNew inventory.ID = "src/inv/2026-10-24T03-00Z"

	rowOld = `tr:has([data-run="src/inv/2026-10-22T03-00Z"])`
	rowMid = `tr:has([data-run="src/inv/2026-10-23T03-00Z"])`
	rowNew = `tr:has([data-run="src/inv/2026-10-24T03-00Z"])`

	runsURL = "/runs/src/inv"
)

var someObjects = map[string]uint64{"a/x": 5 << 30, "b/y": 3}

// synced waits until the page's job stream has caught up.
func (tb *tab) synced(streams *atomic.Int64, want int64) {
	tb.t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for streams.Load() < want {
		if time.Now().After(deadline) {
			tb.t.Fatalf("%d job streams opened, want %d", streams.Load(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
}

// countRequests counts requests whose path starts with prefix.
func (u *uiServer) countRequests(prefix string) *atomic.Int64 {
	var n atomic.Int64
	u.intercept(func(_ http.ResponseWriter, r *http.Request) bool {
		if strings.HasPrefix(r.URL.Path, prefix) {
			n.Add(1)
		}

		return false
	})

	return &n
}

// The Overview re-renders once per change, not forever: with the stream
// down its HTML gets ahead of the last job snapshot, which used to look
// like a change after every re-render.
func TestBrowser_OverviewDoesNotRefetchInALoop(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runNew, someObjects)
	u.src.holdBuilds()
	tb := newTab(t)
	tb.open(u.url + "/")
	running := `document.querySelector('[data-live-inv][data-job-state=running]')`
	tb.click(`#overview button[id$="-load"]`)
	tb.wait(running)
	first := eval[string](tb, running+`.dataset.jobId`)

	var pages atomic.Int64
	u.intercept(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/" {
			pages.Add(1)
		}
		if r.URL.Path != "/api/jobs/stream" {
			return false
		}
		w.WriteHeader(http.StatusServiceUnavailable)

		return true
	})
	u.ts.CloseClientConnections()
	for _, path := range []string{"/api/jobs/" + first + "/cancel", "/partials/discovered/" + string(runNew) + "/load"} {
		time.Sleep(300 * time.Millisecond)
		if code := eval[int](tb, `fetch('`+path+`', {method: 'POST'}).then(r => r.status)`); code != http.StatusAccepted {
			t.Fatalf("%s: %d", path, code)
		}
	}
	tb.wait(running + `?.dataset.jobId && ` + running + `.dataset.jobId !== '` + first + `'`)
	before := pages.Load()
	time.Sleep(2 * time.Second)
	if n := pages.Load() - before; n > 1 {
		t.Errorf("%d renders in 2s with nothing happening, want at most the poll's one", n)
	}
}

// Everything that changed while the stream was down shows once it is
// back, without a job to say so.
func TestBrowser_ReconnectCatchesUp(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runNew, someObjects)
	u.load(runNew)
	streams := u.countRequests("/api/jobs/stream")
	for _, path := range []string{runsURL, "/"} {
		tb := newTab(t)
		tb.open(u.url + path)
		tb.synced(streams, streams.Load())
		tb.wait(`document.querySelectorAll('[data-live-jobs] a[href*="/browse?"]').length === 1`)
		var down atomic.Bool
		down.Store(true)
		u.intercept(func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path != "/api/jobs/stream" || !down.Load() {
				return false
			}
			w.WriteHeader(http.StatusServiceUnavailable)

			return true
		})
		u.ts.CloseClientConnections()
		time.Sleep(300 * time.Millisecond)
		if err := u.manager.Unload(t.Context(), runNew); err != nil {
			t.Fatal(err)
		}
		time.Sleep(300 * time.Millisecond)
		down.Store(false)
		tb.wait(`document.querySelectorAll('[data-live-jobs] a[href*="/browse?"]').length === 0`)
		u.load(runNew)
	}
}

// A new run shows up, its neighbours' rows change with it, and a run
// that S3 drops is marked, all without a reload.
func TestBrowser_ListingChangesShow(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runOld, someObjects)
	u.load(runOld)
	u.relist()
	streams := u.countRequests("/api/jobs/stream")
	tb := newTab(t)
	tb.open(u.url + runsURL)
	tb.synced(streams, 1)
	u.src.addRun(runNew, someObjects)
	u.relist()
	tb.wait(`document.querySelector('` + rowNew + ` button[id$="-load"]')`)
	u.load(runNew)
	tb.wait(`document.querySelector('` + rowNew + `').innerText.includes('Compare')`)
	u.src.removeRun(runOld)
	u.relist()
	tb.wait(`document.querySelector('` + rowOld + `').innerText.includes('No longer in S3')`)
	tb.open(u.url + "/")
	tb.synced(streams, 2)
	second := `document.getElementById('ov-src_2fsecond')`
	u.src.addRun("src/second/2026-10-24T03-00Z", someObjects)
	u.relist()
	tb.wait(second)
	u.src.removeRun("src/second/2026-10-24T03-00Z")
	u.relist()
	tb.wait(`!` + second)
	u.src.failListing(errListDenied)
	u.relist()
	tb.wait(`document.querySelector('[data-listing-notice]')?.innerText.includes('Access denied')`)
}

// Loading a run between two loaded ones changes what the newer one is
// compared with.
func TestBrowser_NeighboursFollowALoad(t *testing.T) {
	u := newUIServer(t)
	for _, id := range []inventory.ID{runOld, runMid, runNew} {
		u.src.addRun(id, someObjects)
	}
	u.load(runOld)
	u.load(runNew)
	tb := newTab(t)
	tb.open(u.url + runsURL + "?all=true")
	compares := func(day string) string {
		return `document.querySelector('` + rowNew + ` a[href*="/compare"]').href.includes('from=src%2Finv%2F2026-10-` + day + `')`
	}
	tb.wait(compares("22"))
	tb.click(rowMid + ` button[id$="-load"]`)
	tb.wait(compares("23"))
	if !eval[bool](tb, `!!document.querySelector('`+rowMid+`')`) {
		t.Error("the refresh closed the older runs")
	}
}

// An action keeps the keyboard where it was: on the same button, else
// in the same row.
func TestBrowser_FocusSurvivesActionsAndRefreshes(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runNew, someObjects)
	release := u.src.holdBuilds()
	tb := newTab(t)
	tb.open(u.url + runsURL)
	eval[bool](tb, `(document.querySelector('`+rowNew+` button[id$="-load"]').focus(), true)`)
	tb.press("\r")
	inRow := `document.activeElement.closest('` + rowNew + `')`
	tb.wait(`document.querySelector('` + rowNew + ` button[id$="-cancel"]') && ` + inRow)
	eval[bool](tb, `(document.querySelector('`+rowNew+` button[id$="-cancel"]').focus(), true)`)
	release()
	tb.wait(`document.querySelector('` + rowNew + ` a[href*="/browse"]') && ` + inRow)

	// An open log stays open over a refresh, with the focus on its link.
	link := `document.querySelector('` + rowNew + ` a[id$="-log"]')`
	tb.wait(link + `['htmx-internal-data']?.initHash`) // until then it is a plain link
	eval[bool](tb, `(`+link+`.focus(), true)`)
	tb.press("\r")
	tb.wait(`document.querySelector('tr.log') && document.querySelector('#runs')['htmx-internal-data']?.initHash`)
	eval[bool](tb, `(document.querySelector('#runs')._old = true, htmx.trigger('#runs', 'live-refresh'), true)`)
	tb.wait(`!document.querySelector('#runs')._old`)
	tb.wait(`document.querySelector('tr.log') && document.activeElement === ` + link)
}

// Clocks count on the server's time, whatever the browser's clock says.
func TestBrowser_ClocksIgnoreSkew(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runNew, someObjects)
	u.src.holdBuilds()
	tb := newTab(t)
	tb.runFirst(`(() => { const now = Date.now.bind(Date); Date.now = () => now() + 3600e3; })()`)
	tb.open(u.url + runsURL)
	tb.click(rowNew + ` button[id$="-load"]`)
	tb.wait(`document.querySelector('` + rowNew + ` [data-job-state=running]')`)
	tb.click(rowNew + ` a[id$="-log"]`)
	tb.wait(`/^\d+s$/.test(document.querySelector('[data-elapsed-since]')?.textContent || '')`)
	time.Sleep(2500 * time.Millisecond)
	if got := eval[string](tb, `document.querySelector('[data-elapsed-since]').textContent`); len(got) > 3 || !strings.HasSuffix(got, "s") {
		t.Errorf("elapsed %q a few seconds into the build", got)
	}
	// Half done and standing still, the step has at least as long to go.
	time.Sleep(4 * time.Second)
	if text := eval[string](tb, `document.querySelector('`+rowNew+` [data-live-text]').textContent`); !strings.Contains(text, "s left") {
		t.Errorf("a step that overran its estimate reads %q", text)
	}
}

// A hidden tab holds no stream; back in view it shows what it missed.
func TestBrowser_HiddenTabReleasesItsStream(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runNew, someObjects)
	u.load(runNew)
	var open, opened atomic.Int64
	u.intercept(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/api/jobs/stream" {
			return false
		}
		open.Add(1)
		opened.Add(1)
		defer open.Add(-1)
		u.router.ServeHTTP(w, r)

		return true
	})
	tb := newTab(t)
	tb.open(u.url + runsURL)
	tb.synced(&opened, 1)
	show := func(hidden string) {
		eval[bool](tb, `(Object.defineProperty(document, 'hidden', {configurable: true, value: `+hidden+`}), document.dispatchEvent(new Event('visibilitychange')), true)`)
	}
	show("true")
	deadline := time.Now().Add(waitTimeout)
	for open.Load() > 0 {
		if time.Now().After(deadline) {
			t.Fatal("the hidden tab kept its stream")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := u.manager.Unload(t.Context(), runNew); err != nil {
		t.Fatal(err)
	}
	show("false")
	tb.wait(`document.querySelector('` + rowNew + ` button[id$="-load"]')`)
}
