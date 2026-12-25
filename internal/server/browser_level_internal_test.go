//go:build browser

package server

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chromedp/chromedp"
	"github.com/eunmann/s3-inv-db/internal/inventory"
)

const uiNext inventory.ID = "src/inv/2026-10-25T03-00Z"

const (
	browseURL  = "/browse?inventory=src%2Finv&run=2026-10-24T03-00Z"
	compareURL = "/compare?from=src%2Finv%2F2026-10-24T03-00Z&to=src%2Finv%2F2026-10-25T03-00Z&show_unchanged=true"
	levelReady = `!document.querySelector('.htmx-request, .htmx-settling, [aria-busy]')`
)

func levelServer(t *testing.T, objects map[string]uint64) *uiServer {
	t.Helper()
	u := newUIServer(t)
	for _, id := range []inventory.ID{uiRun, uiNext} {
		u.src.addRun(id, objects)
		u.load(id)
	}

	return u
}

// Of two levels asked for in quick succession the last one is shown,
// whichever answer arrives last.
func TestBrowser_LastLevelAskedForWins(t *testing.T) {
	u := levelServer(t, wideObjects())
	for target, page := range map[string]string{"#browse-target": browseURL, "#compare-target": compareURL} {
		release := make(chan struct{})
		letGo := sync.OnceFunc(func() { close(release) })
		t.Cleanup(letGo)
		held := make(chan struct{})
		var once sync.Once
		u.intercept(func(_ http.ResponseWriter, r *http.Request) bool {
			if r.Header.Get("HX-Request") != "" && r.URL.Query().Get("prefix") == "dir01/" {
				once.Do(func() { close(held) })
				<-release
			}

			return false
		})
		tb := newTab(t)
		tb.open(u.url + page)
		tb.click(target + ` td a[href*="dir01"]`)
		<-held
		tb.click(target + ` td a[href*="dir02"]`)
		tb.wait(`document.getElementById('level-title').innerText.includes('dir02/') && ` + levelReady)
		letGo()
		eval[bool](tb, `new Promise(r => setTimeout(() => r(true), 300))`)
		if got := eval[string](tb, `document.getElementById('level-title').innerText`); !strings.Contains(got, "dir02/") {
			t.Errorf("%s shows %q after the older answer arrived, want dir02/", target, got)
		}
		if got := eval[string](tb, `new URLSearchParams(location.search).get('prefix') + '|' + document.getElementById('prefix').value`); got != "dir02/|dir02/" {
			t.Errorf("%s: address and prefix box are %q, want dir02/ in both", target, got)
		}
	}
}

// A click that means "in a new tab" is the browser's, not htmx's.
func TestBrowser_ModifiedClickOpensATab(t *testing.T) {
	u := levelServer(t, wideObjects())
	for _, page := range []string{browseURL, compareURL} {
		pages := make(chan bool, 8)
		u.intercept(func(_ http.ResponseWriter, r *http.Request) bool {
			if r.URL.Query().Get("prefix") == "dir01/" {
				pages <- r.Header.Get("HX-Request") == ""
			}

			return false
		})
		tb := newTab(t)
		tb.open(u.url + page)
		tb.click(`td a[href*="dir01"]`, chromedp.ButtonModifiers(chromedp.ModifierCtrl))
		select {
		case whole := <-pages:
			if !whole {
				t.Errorf("%s: Ctrl+click asked for a level to swap in, want a page of its own", page)
			}
		case <-time.After(waitTimeout):
			t.Errorf("%s: Ctrl+click opened nothing", page)
		}
		if got := eval[string](tb, `location.search`); strings.Contains(got, "prefix") {
			t.Errorf("%s: Ctrl+click moved this tab to %s", page, got)
		}
	}
}

// Focus never falls back to the top of the page: it follows into a new
// level's title and stays on a control the new level still has. Each
// swap is announced.
func TestBrowser_FocusFollowsTheLevel(t *testing.T) {
	u := levelServer(t, wideObjects())
	for target, page := range map[string]string{"#browse-target": browseURL, "#compare-target": compareURL} {
		tb := newTab(t)
		tb.open(u.url + page + "&page_size=40")
		focused := func() string { return eval[string](tb, `document.activeElement.id`) }
		pageNo := func(n int) {
			tb.wait(fmt.Sprintf(`document.body.innerText.includes('Page %d of 3') && %s`, n, levelReady))
		}
		follow := func(selector string) {
			eval[bool](tb, `(document.querySelector('`+selector+`').focus(), true)`)
			tb.press("\r")
		}
		follow("#level-next-top")
		pageNo(2)
		if got := focused(); got != "level-next-top" {
			t.Errorf("%s: after Next, focus is on %q, want it still on Next", target, got)
		}
		follow("#level-next-top")
		pageNo(3)
		// Browse swaps only the children, so it stays among their links.
		if got, want := focused(), map[string]string{"#browse-target": "level-prev-top", "#compare-target": "level-title"}[target]; got != want {
			t.Errorf("%s: on the last page, focus is on %q, want %q", target, got, want)
		}
		follow("#sort-segment")
		pageNo(1)
		if got := focused(); got != "sort-segment" {
			t.Errorf("%s: after sorting, focus is on %q, want the header", target, got)
		}
		follow(target + ` td a[href*="dir0"]`)
		tb.wait(`document.getElementById('level-title').innerText.includes('dir0')`)
		if got := focused(); got != "level-title" {
			t.Errorf("%s: after drilling, focus is on %q, want the title", target, got)
		}
		if got := eval[string](tb, `document.querySelector('[data-live-announce]').textContent`); !strings.HasPrefix(got, "Showing dir0") {
			t.Errorf("%s: announced %q", target, got)
		}
	}
}

// TestBrowser_BreadcrumbOpensTheWholeLevel: the title and totals follow a
// breadcrumb, not only the children.
func TestBrowser_BreadcrumbOpensTheWholeLevel(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runOld, map[string]uint64{"a/b/x": 7, "a/c/x": 9, "d": 1})
	u.load(runOld)
	tb := newTab(t)
	tb.open(u.url + "/browse?inventory=src%2Finv&prefix=a%2Fb%2F")
	tb.click(`#level-title a[href*="prefix=a%2F"]`)
	tb.wait(`document.getElementById('prefix').value === 'a/'`)
	if hero := eval[string](tb, `document.querySelector('.hero').innerText`); !strings.Contains(hero, "16 B") {
		t.Errorf("totals of a/: %q", hero)
	}
}

// Back with the server gone is the browser's own error, not a page that
// silently stays where it was.
func TestBrowser_BackReportsAnUnreachableServer(t *testing.T) {
	u := levelServer(t, wideObjects())
	tb := newTab(t)
	tb.open(u.url + browseURL)
	tb.click(`td a[href*="dir01"]`)
	tb.wait(`location.search.includes('dir01') && ` + levelReady)
	u.intercept(func(w http.ResponseWriter, _ *http.Request) bool {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)

			return true
		}
		_ = conn.Close()

		return true
	})
	eval[bool](tb, `(setTimeout(() => history.back(), 0), true)`)
	tb.wait(`!document.getElementById('level-title')`)
}

// Names of any length wrap beside their numbers: nothing scrolls
// sideways, and a phone shows every number a wide screen does.
func TestBrowser_LevelsFitTheScreen(t *testing.T) {
	long := strings.Repeat("a-very-long-segment-name-", 40)
	u := levelServer(t, map[string]uint64{long + "/x/y": 5 << 30, "short/x/y": 3 << 30, "top": 1 << 30})
	for target, page := range map[string]string{"#browse-target": browseURL, "#compare-target": compareURL} {
		tb := newTab(t)
		for _, width := range []int64{320, 375, 768, 1024, 1280} {
			tb.resize(width, 900)
			tb.open(u.url + page)
			if over := eval[float64](tb, `Math.max(document.documentElement.scrollWidth - innerWidth, ...[...document.querySelectorAll('`+target+` table')].map(e => e.scrollWidth - e.clientWidth))`); over > 0 {
				t.Errorf("%s at %dpx: %gpx off screen", target, width, over)
			}
			row := eval[string](tb, `[...document.querySelectorAll('`+target+` .stack tbody tr')].find(r => r.innerText.includes('short/')).innerText`)
			for _, want := range []string{"short/", "3.00 GiB", "$0.07"} {
				if !strings.Contains(row, want) {
					t.Errorf("%s at %dpx: the row for short/ shows %q, lacks %q", target, width, row, want)
				}
			}
		}
	}
}

// Compare's To offers only the other runs of From's configuration, and
// lets go of a choice that stops being one.
func TestBrowser_ComparePickersStayAPair(t *testing.T) {
	u := levelServer(t, map[string]uint64{"a/x": 1})
	const other = "other/inv/2026-10-24T03-00Z"
	u.src.addRun(other, map[string]uint64{"a/x": 1})
	u.load(other)
	tb := newTab(t)
	tb.open(u.url + compareURL)
	pick := func(id inventory.ID) string {
		return eval[string](tb, fmt.Sprintf(`(() => {
			const from = document.getElementById('from'), to = document.getElementById('to');
			from.value = %q; from.dispatchEvent(new Event('change'));
			return to.value + '|' + [...to.options].filter(o => o.value && !o.disabled && !o.parentNode.disabled).map(o => o.value).join();
		})()`, id))
	}
	if got, want := pick(uiNext), "|"+string(uiRun); got != want {
		t.Errorf("From = To's run: To is %q, want %q", got, want)
	}
	if got, want := pick(other), "|"; got != want {
		t.Errorf("From of another configuration: To is %q, want %q", got, want)
	}
	if got, want := pick(""), "|"; !strings.HasPrefix(got, want) || strings.Count(got, ",") != 2 {
		t.Errorf("no From: To is %q, want every run offered", got)
	}
}

// A large level's page asks for the row of its direct objects by itself.
func TestBrowser_LargeLevelShowsDirectObjects(t *testing.T) {
	u := newUIServer(t)
	objects := map[string]uint64{"top": 5 << 30}
	for i := range inventory.LevelCacheMinChildren {
		objects[fmt.Sprintf("p%d/x", i)] = 1
	}
	u.src.addRun(runNew, objects)
	u.load(runNew)
	held := make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	defer release()
	u.intercept(func(_ http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/partials/browse/direct" {
			<-held
		}

		return false
	})
	tb := newTab(t)
	tb.open(u.url + browseURL)
	tb.wait(`document.querySelector('tr[data-direct].htmx-request')`)
	if !eval[bool](tb, `!document.querySelector('#browse-target').matches('.htmx-request, [aria-busy]')`) {
		t.Error("the page reads as loading while its direct objects are read")
	}
	release()
	tb.wait(`document.querySelector('tr[data-direct]:not([hidden])')?.innerText.includes('objects directly here')`)
	if n := eval[int](tb, `document.querySelectorAll('tr[data-direct]').length`); n != 1 {
		t.Errorf("%d direct rows, want 1", n)
	}
}
