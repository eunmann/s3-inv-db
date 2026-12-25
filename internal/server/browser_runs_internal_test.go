//go:build browser

package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
)

// Every cell of a run's and an inventory's row stays readable at every
// width, with the log open too, and nothing scrolls sideways.
func TestBrowser_TablesFitEveryWidth(t *testing.T) {
	u := newUIServer(t)
	for _, id := range []inventory.ID{runOld, runMid, runNew} {
		u.src.addRun(id, someObjects)
	}
	u.load(runOld)
	u.load(runMid)
	tb := newTab(t)
	for _, width := range []int64{320, 375, 640, 768, 1024, 1280} {
		tb.resize(width, 800)
		for _, path := range []string{"/", runsURL, runsURL + "?log=2026-10-23T03-00Z"} {
			tb.open(u.url + path)
			tb.frames()
			got := eval[string](tb, `(() => {
				const cut = [...document.querySelectorAll('table a, table button, td')].filter(e => {
					if (!e.checkVisibility()) return false;
					const r = e.getBoundingClientRect(), box = e.closest('section, .p').getBoundingClientRect();
					return r.left < box.left - 1 || r.right > box.right + 1 || e.scrollWidth > e.clientWidth + 1 && e.clientWidth > 0;
				}).map(e => e.innerText.slice(0, 30));
				return JSON.stringify({cut, over: document.documentElement.scrollWidth - innerWidth});
			})()`)
			var m struct {
				Cut  []string `json:"cut"`
				Over float64  `json:"over"`
			}
			if err := json.Unmarshal([]byte(got), &m); err != nil {
				t.Fatal(err)
			}
			if len(m.Cut) > 0 || m.Over > 0 {
				t.Errorf("%s at %dpx: %s", path, width, got)
			}
		}
	}
}

// A run's log opens under its row, keeps the focus on its link, stays
// open over a reload and leaves Back alone.
func TestBrowser_LogOpensInPlace(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runOld, someObjects)
	u.src.addRun(runNew, someObjects)
	u.load(runNew)
	tb := newTab(t)
	tb.open(u.url + "/about")
	tb.open(u.url + runsURL)
	link := `document.querySelector('` + rowNew + ` a[id$="-log"]')`
	eval[bool](tb, `(`+link+`.focus(), true)`)
	tb.press("\r")
	open := `document.querySelector('` + rowNew + ` + tr.log')`
	tb.wait(open + ` && document.activeElement === ` + link + ` && location.search.includes('log=2026-10-24')`)
	tb.open(eval[string](tb, `location.href`))
	tb.wait(open)
	tb.press("\t")
	eval[bool](tb, `(`+link+`.focus(), true)`)
	tb.press("\r")
	tb.wait(`!` + open + ` && location.search === ''`)
	eval[bool](tb, `(setTimeout(() => history.back(), 0), true)`)
	tb.wait(`location.pathname === '/about'`)
}

// A listing that brings many runs at once costs the Overview a few
// requests, not one for each.
func TestBrowser_ListingRefreshesTheOverviewOnce(t *testing.T) {
	const configs = 30
	u := newUIServer(t)
	add := func(run string) {
		for i := range configs {
			u.src.addRun(inventory.ID(fmt.Sprintf("src/inv%02d/%s", i, run)), someObjects)
		}
		u.relist()
	}
	add("2026-10-22T03-00Z")
	var streams, pages atomic.Int64
	u.intercept(func(_ http.ResponseWriter, r *http.Request) bool {
		switch r.URL.Path {
		case "/api/jobs/stream":
			streams.Add(1)
		case "/":
			pages.Add(1)
		}

		return false
	})
	tb := newTab(t)
	tb.open(u.url + "/")
	tb.synced(&streams, 1)
	before := pages.Load()
	add("2026-10-24T03-00Z")
	tb.wait(fmt.Sprintf(`document.querySelectorAll('[data-run$="2026-10-24T03-00Z"]').length === %d`, configs))
	time.Sleep(time.Second)
	if n := pages.Load() - before; n > 2 {
		t.Errorf("%d requests for one listing, want at most 2", n)
	}
}

// Browse says what happened to the run shown and to newer ones, and
// never changes what is shown by itself.
func TestBrowser_BrowseFollowsItsInventory(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runOld, someObjects)
	u.load(runOld)
	u.relist()
	streams := u.countRequests("/api/jobs/stream")
	tb := newTab(t)
	tb.open(u.url + "/browse?inventory=src%2Finv")
	tb.synced(streams, 1)
	note := `document.getElementById('run-note').innerText`
	tb.wait(note + `.trim() === ''`)
	u.src.addRun(runNew, map[string]uint64{"new/x": 1})
	u.relist()
	tb.wait(note + `.includes("24 Oct run isn't loaded")`)
	release := u.src.holdBuilds()
	tb.click(`#run-note button[id$="-load"]`)
	tb.wait(note + `.includes('Loading the 24 Oct run')`)
	release()
	tb.wait(note + `.includes('24 Oct run is loaded')`)
	if text := eval[string](tb, `document.getElementById('children').innerText`); text == "" || eval[bool](tb, `document.getElementById('children').innerText.includes('new/')`) {
		t.Errorf("the level changed under the reader: %q", text)
	}
	tb.click(`#sort-objects`)
	tb.wait(`document.querySelector('#sort-objects').closest('th').ariaSort === 'descending'`)
	if eval[bool](tb, `document.getElementById('children').innerText.includes('new/')`) {
		t.Error("sorting switched to the newer run")
	}
	if eval[bool](tb, `location.search.includes('run=')`) {
		t.Error("the address names the default run")
	}
	if err := u.manager.Unload(t.Context(), runOld); err != nil {
		t.Fatal(err)
	}
	tb.wait(note + `.includes('The run shown was unloaded')`)
	tb.click(`#run-note a`)
	tb.wait(`document.getElementById('children')?.innerText.includes('new/')`)
}
