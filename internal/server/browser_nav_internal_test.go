//go:build browser

package server

import (
	"fmt"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/inventory"
)

const uiRun inventory.ID = "src/inv/2026-10-24T03-00Z"

// wideObjects has 90 folders at the root, and 90 in a middle one and in
// the last, so those levels are several screens tall.
func wideObjects() map[string]uint64 {
	objects := map[string]uint64{}
	for i := range 90 {
		objects[fmt.Sprintf("dir%02d/a/x", i)] = uint64(100_000 - 1000*i)
		objects[fmt.Sprintf("dir45/sub%02d/x", i)] = 1
		objects[fmt.Sprintf("dir89/sub%02d/x", i)] = 1
	}

	return objects
}

// A new level that starts above the viewport is brought into view,
// whether the browser kept the scroll offset or anchored it to the old
// level's rows.
func TestBrowser_DrillDownShowsTheTopOfTheLevel(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(uiRun, wideObjects())
	u.load(uiRun)
	tb := newTab(t)
	for _, dir := range []string{"dir45", "dir89"} {
		tb.open(u.url + "/browse?inventory_id=src%2Finv%2F2026-10-24T03-00Z")
		tb.click(`#browse-target td a[href*="` + dir + `"]`)
		tb.wait(`document.getElementById('browse-target').innerText.includes('sub00/') && !document.querySelector('.htmx-request')`)
		tb.frames()
		if top := eval[float64](tb, `document.getElementById('browse-target').getBoundingClientRect().top`); top < 0 || top > 900 {
			t.Errorf("after drilling into %s, the new level starts %gpx from the viewport's top; want it in view", dir, top)
		}
	}
}

// With the level's top still on screen nothing may scroll at all.
func TestBrowser_SortKeepsAVisibleLevelInPlace(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(uiRun, wideObjects())
	u.load(uiRun)
	tb := newTab(t)
	tb.open(u.url + "/browse?inventory_id=src%2Finv%2F2026-10-24T03-00Z")
	eval[bool](tb, `(window.scrollTo(0, 200), true)`)
	before := eval[float64](tb, `window.scrollY`)
	tb.click(`#browse-target th a[href*="sort=objects"]`)
	tb.wait(`location.search.includes('sort=objects') && !document.querySelector('.htmx-request')`)
	tb.frames()
	if after := eval[float64](tb, `window.scrollY`); after != before {
		t.Errorf("sorting moved the page from %gpx to %gpx; want it left alone while the level's top is visible", before, after)
	}
}
