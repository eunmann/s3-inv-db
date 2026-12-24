//go:build browser

package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chromedp/chromedp/kb"
	"github.com/eunmann/s3-inv-db/internal/inventory"
)

// Two quick changes to one auto-load form both reach the server, in
// order, and neither resets the other.
func TestBrowser_AutoLoadFormKeepsQuickChanges(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runNew, someObjects)
	u.intercept(func(_ http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodPost {
			time.Sleep(300 * time.Millisecond)
		}

		return false
	})
	tb := newTab(t)
	tb.open(u.url + "/inventories")
	eval[bool](tb, `(() => {
		const form = document.querySelector('[data-autoload-form]');
		const box = form.querySelector('[type=checkbox]'), keep = form.querySelector('[name=retention]');
		const change = (el) => el.dispatchEvent(new Event('change', {bubbles: true}));
		box.checked = true; change(box);
		setTimeout(() => { keep.value = '7'; change(keep); }, 50);
		setTimeout(() => { keep.value = '30'; change(keep); }, 100);
		return true;
	})()`)
	tb.wait(`document.querySelector('[data-autoload-status]').textContent === 'Saved' && document.querySelector('[name=retention]').defaultValue === '30'`)
	if !eval[bool](tb, `document.querySelector('[type=checkbox]').checked && document.querySelector('[name=retention]').value === '30'`) {
		t.Error("the form lost a change")
	}
	configs, err := u.configStore.List(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(configs) != 1 || !configs[0].AutoLoad || configs[0].RetentionCount != 30 {
		t.Errorf("stored %+v, want auto-load on keeping 30", configs)
	}
}

// A setting that wasn't saved says so and goes back, for a refusal and
// for a server that is gone.
func TestBrowser_AutoLoadFormReportsFailures(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runNew, someObjects)
	tb := newTab(t)
	for _, tc := range []struct {
		answer func(w http.ResponseWriter)
		want   string
	}{
		{func(w http.ResponseWriter) { http.Error(w, `{"error":"no such luck"}`, http.StatusConflict) }, "Not saved: no such luck"},
		{func(http.ResponseWriter) { panic(http.ErrAbortHandler) }, "Not saved: the server can't be reached"},
	} {
		u.intercept(func(w http.ResponseWriter, r *http.Request) bool {
			if r.Method != http.MethodPost {
				return false
			}
			tc.answer(w)

			return true
		})
		tb.open(u.url + "/inventories")
		tb.click(`[data-autoload-form] [type=checkbox]`)
		tb.wait(`document.querySelector('[data-autoload-status]').textContent === ` + strconv.Quote(tc.want))
		if eval[bool](tb, `document.querySelector('[data-autoload-form] [type=checkbox]').checked`) {
			t.Errorf("%s: the box still shows what wasn't saved", tc.want)
		}
	}
}

// Every run column stays readable at every width, with the drawer open
// too, and nothing scrolls sideways.
func TestBrowser_RunListFitsEveryWidth(t *testing.T) {
	u := newUIServer(t)
	for _, id := range []inventory.ID{runOld, runNew} {
		u.src.addRun(id, someObjects)
	}
	u.load(runOld)
	u.load(runNew)
	tb := newTab(t)
	for _, width := range []int64{360, 375, 640, 768, 1024, 1280} {
		tb.resize(width, 800)
		tb.open(u.url + "/inventories")
		for _, drawer := range []bool{false, true} {
			if drawer {
				if width < 640 {
					continue
				}
				tb.click(rowNew + ` [data-drawer-open]`)
				tb.wait(`document.querySelector('#run-drawer[data-open]')`)
			}
			tb.frames()
			got := eval[string](tb, `(() => {
				const cells = [...document.querySelector('`+rowNew+`').cells].map(c => c.getBoundingClientRect().width);
				const clipped = [...document.querySelectorAll('`+rowNew+` a, `+rowNew+` button')].filter(e => {
					const r = e.getBoundingClientRect(), c = e.closest('td').getBoundingClientRect(); return r.right > c.right + 1; }).length;
				return JSON.stringify({least: Math.min(...cells), clipped, over: document.documentElement.scrollWidth - innerWidth});
			})()`)
			var m struct {
				Least   float64 `json:"least"`
				Clipped float64 `json:"clipped"`
				Over    float64 `json:"over"`
			}
			if err := json.Unmarshal([]byte(got), &m); err != nil {
				t.Fatal(err)
			}
			if m.Least < 200 || m.Clipped > 0 || m.Over > 0 {
				t.Errorf("at %dpx, drawer open %v: %s", width, drawer, got)
			}
		}
	}
}

// Opening and closing drawers leaves Back alone, and a reload reopens
// the run the address names.
func TestBrowser_DrawerAndHistory(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runOld, someObjects)
	u.src.addRun(runNew, someObjects)
	u.load(runOld)
	tb := newTab(t)
	tb.open(u.url + "/help")
	tb.open(u.url + "/inventories")
	closed := `!document.querySelector('#run-drawer[data-open]')`
	for _, row := range []string{rowNew, rowOld} {
		tb.click(row + ` [data-drawer-open]`)
		tb.wait(`document.activeElement.closest('#run-drawer[data-open]') && location.hash.startsWith('#run=')`)
		tb.press(kb.Escape)
		tb.wait(closed + ` && location.hash === '' && document.activeElement.matches('` + row + ` [data-drawer-open]')`)
	}
	if shadow := eval[float64](tb, `document.querySelector('#run-drawer').getClientRects().length`); shadow != 0 {
		t.Error("the closed drawer still draws at the page's edge")
	}
	tb.open(u.url + "/help")
	tb.open(u.url + "/inventories#run=src/inv/2020-01-01T00-00Z")
	tb.wait(`document.querySelector('#run-drawer[data-open]')?.innerText.includes('no longer in S3') && document.activeElement.closest('#run-drawer')`)
	if eval[bool](tb, `!!document.querySelector('#run-drawer [hx-post]')`) {
		t.Error("a run that isn't in S3 offers actions")
	}
	tb.press(kb.Escape)
	tb.wait(closed + ` && location.hash === ''`)
	eval[bool](tb, `(location.hash = '#run=src%2finv%2f2026-10-22T03-00Z', true)`)
	tb.wait(`document.querySelector('#run-drawer[data-open]')?.innerText.includes('2026-10-22')`)
	eval[bool](tb, `(history.back(), true)`)
	tb.wait(`location.hash === ''`)
	eval[bool](tb, `(history.back(), true)`)
	tb.wait(`location.pathname === '/help'`)
}

// On a phone the drawer covers the page, so it holds the focus.
func TestBrowser_PhoneDrawerHoldsFocus(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runNew, someObjects)
	u.load(runNew)
	tb := newTab(t)
	tb.resize(375, 800)
	tb.open(u.url + "/inventories")
	tb.click(rowNew + ` [data-drawer-open]`)
	tb.wait(`document.querySelector('#run-drawer[aria-modal=true]') && document.activeElement.closest('#run-drawer')`)
	if w := eval[float64](tb, `document.querySelector('#run-drawer').getBoundingClientRect().width`); w != 375 {
		t.Errorf("drawer %gpx wide on a 375px screen", w)
	}
	for range 15 {
		tb.press(kb.Tab)
		if !eval[bool](tb, `!!document.activeElement.closest('#run-drawer')`) {
			t.Fatal("Tab left the drawer")
		}
	}
}

// The list isn't replaced under someone changing a setting.
func TestBrowser_ListingWaitsForAnEdit(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runNew, someObjects)
	u.relist()
	var once sync.Once
	seen := make(chan struct{})
	u.intercept(func(_ http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/api/jobs/stream" {
			once.Do(func() { close(seen) })
		}

		return false
	})
	tb := newTab(t)
	tb.open(u.url + "/inventories")
	<-seen
	time.Sleep(200 * time.Millisecond)
	eval[bool](tb, `(() => { const i = document.querySelector('[name=retention]'); i.focus(); i.select(); return true; })()`)
	tb.press("9")
	u.src.addRun("src/second/2026-10-24T03-00Z", someObjects)
	u.relist()
	time.Sleep(1500 * time.Millisecond)
	if got := eval[string](tb, `document.activeElement.value`); got != "9" {
		t.Errorf("the box being edited shows %q", got)
	}
	tb.press(kb.Tab)
	tb.wait(`document.querySelector('[data-run-group="src/second"]')`)
	if got := eval[string](tb, `document.querySelector('#retention-src_2finv').value`); got != "9" {
		t.Errorf("after the refresh the setting is %q, want the saved 9", got)
	}
}

// Runs added to several inventories at once cost one request each.
func TestBrowser_InventoriesRefreshOnce(t *testing.T) {
	u := newUIServer(t)
	const configs = 8
	add := func(run string) {
		for i := range configs {
			u.src.addRun(inventory.ID(fmt.Sprintf("src/inv%d/%s", i, run)), someObjects)
		}
		u.relist()
	}
	add("2026-10-23T03-00Z")
	var streams, groups atomic.Int64
	u.intercept(func(_ http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/api/jobs/stream" {
			streams.Add(1)
		} else if strings.HasPrefix(r.URL.Path, "/partials/runs/") {
			groups.Add(1)
		}

		return false
	})
	tb := newTab(t)
	tb.open(u.url + "/inventories")
	tb.synced(&streams, 1)
	add("2026-10-24T03-00Z")
	tb.wait(fmt.Sprintf(`document.querySelectorAll('tr[data-live-inv$="2026-10-24T03-00Z"]').length === %d`, configs))
	time.Sleep(time.Second)
	if n := groups.Load(); n != configs {
		t.Errorf("%d requests for %d changed inventories, want one each", n, configs)
	}
}

// A ticked auto-load box keeps the focus but is no edit in progress.
func TestBrowser_ListingShowsWithACheckboxFocused(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runNew, someObjects)
	u.relist()
	streams := u.countRequests("/api/jobs/stream")
	tb := newTab(t)
	tb.open(u.url + "/inventories")
	tb.synced(streams, 1)
	eval[bool](tb, `(() => { document.querySelector('[data-autoload-form] [type=checkbox]').focus(); return true; })()`)
	u.src.addRun("src/second/2026-10-24T03-00Z", someObjects)
	u.relist()
	tb.wait(`document.querySelector('[data-run-group="src/second"]')`)
}
