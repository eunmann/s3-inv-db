//go:build browser

package server

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/jobs"
)

// contrastJS lists the page's visible texts whose contrast with what is
// behind them is under WCAG AA. Colors are read back from a canvas, so
// any CSS notation works.
const contrastJS = `(() => {
	const ctx = Object.assign(document.createElement('canvas'), {width: 1, height: 1}).getContext('2d', {willReadFrequently: true});
	const rgba = (c) => { ctx.clearRect(0, 0, 1, 1); ctx.fillStyle = c; ctx.fillRect(0, 0, 1, 1); const d = ctx.getImageData(0, 0, 1, 1).data; return [d[0], d[1], d[2], d[3] / 255]; };
	const over = (f, b) => [0, 1, 2].map(i => f[i] * f[3] + b[i] * (1 - f[3])).concat(1);
	const lum = (c) => { const v = c.slice(0, 3).map(x => { x /= 255; return x <= 0.03928 ? x / 12.92 : ((x + 0.055) / 1.055) ** 2.4; }); return 0.2126 * v[0] + 0.7152 * v[1] + 0.0722 * v[2]; };
	const behind = (el) => { const layers = []; for (; el; el = el.parentElement) { const c = rgba(getComputedStyle(el).backgroundColor); layers.push(c); if (c[3] === 1) break; }
		return layers.reverse().reduce((b, c) => over(c, b), [255, 255, 255, 1]); };
	const bad = new Set();
	document.querySelectorAll('details').forEach(d => { d.open = true; });
	const check = (text, el, s) => {
		const size = parseFloat(s.fontSize), large = size >= 24 || (size >= 18.66 && s.fontWeight >= 700);
		const bg = behind(el), fg = over(rgba(s.color), bg);
		const [hi, lo] = [lum(fg), lum(bg)].sort((a, b) => b - a);
		const ratio = (hi + 0.05) / (lo + 0.05);
		if (ratio < (large ? 3 : 4.5)) bad.add(ratio.toFixed(2) + ' ' + JSON.stringify(text.slice(0, 40)) + ' .' + el.className);
	};
	document.querySelectorAll('[data-u]').forEach(el => {
		const s = getComputedStyle(el, '::after');
		if (s.content !== 'none' && el.checkVisibility()) check(el.dataset.u, el, s);
	});
	const walk = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
	while (walk.nextNode()) {
		const text = walk.currentNode.textContent.trim(), el = walk.currentNode.parentElement;
		if (!text || !el || el.closest('script, style, noscript, .sr-only, [aria-disabled=true], :disabled') || !el.checkVisibility({checkOpacity: true})) continue;
		check(text, el, getComputedStyle(el));
	}
	return JSON.stringify([...bad]);
})()`

// Every page's text meets WCAG AA in both themes, in the states a user
// sees: loaded, failed, building, unlisted, and with a log or the storage
// classes open, on a wide and a narrow screen.
func TestBrowser_TextContrast(t *testing.T) {
	u := newUIServer(t)
	u.src.addRun(runOld, someObjects)
	u.src.addRun(runMid, map[string]uint64{"a/x": 9 << 30, "c/z": 3})
	u.load(runOld)
	u.load(runMid)
	u.src.addRun(runNew, someObjects)
	u.src.addRun("src/other/2026-10-24T03-00Z", someObjects)
	u.relist()
	u.src.removeRun(runOld)
	u.relist()
	if err := u.manager.Register(t.Context(), runNew, "inv", "s3://dest/m.json"); err != nil {
		t.Fatal(err)
	}
	failed := jobs.Job{ID: "failed", InventoryID: runNew, Kind: jobs.KindBuild, State: jobs.StateFailed, Error: "AccessDenied", StartedAt: time.Unix(1, 0), FinishedAt: time.Unix(9, 0)}
	if err := u.jobStore.Upsert(t.Context(), failed); err != nil {
		t.Fatal(err)
	}
	u.src.failListing(errListDenied)
	u.relist()
	u.src.holdBuilds()

	tb := newTab(t)
	tb.open(u.url + "/")
	tb.click(`#ov-src_2fother button[id$="-load"]`)
	tb.wait(`document.querySelector('[data-job-state=running]')`)
	old, mid := "src%2Finv%2F2026-10-22T03-00Z", "src%2Finv%2F2026-10-23T03-00Z"
	for _, theme := range []string{"light", "dark"} {
		eval[bool](tb, `(localStorage.setItem('theme', '`+theme+`'), true)`)
		for _, path := range []string{
			"/", runsURL, runsURL + "?log=2026-10-24T03-00Z", "/runs/src/other?log=2026-10-24T03-00Z",
			"/browse", "/browse?inventory=src/inv&prefix=a", "/browse?inventory=src/inv&run=2020-01-01T00-00Z",
			"/compare", "/compare?from=" + old + "&to=" + mid, "/about", "/nowhere",
		} {
			tb.open(u.url + path)
			if want := eval[string](tb, `getComputedStyle(document.documentElement).colorScheme`); want != theme {
				t.Errorf("%s: native controls are %s in the %s theme", path, want, theme)
			}
			for _, width := range []int64{375, 1280} {
				tb.resize(width, 900)
				tb.frames()
				var bad []string
				if err := json.Unmarshal([]byte(eval[string](tb, contrastJS)), &bad); err != nil {
					t.Fatal(err)
				}
				for _, b := range bad {
					t.Errorf("%s %s at %dpx: %s", theme, path, width, b)
				}
			}
		}
	}
}
