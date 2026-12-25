//go:build browser

package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chromedp/cdproto/cdp"
	"github.com/chromedp/cdproto/page"
	"github.com/chromedp/cdproto/runtime"
	"github.com/chromedp/chromedp"
	"github.com/eunmann/s3-inv-db/internal/budget"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/extsort/events"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/go-chi/chi/v5"
	"github.com/rs/zerolog"
)

var errListDenied = errors.New("AccessDenied")

// uiSource is the S3 side of a browser test: the runs it lists, whether
// listing fails, and when a build may finish.
type uiSource struct {
	t *testing.T

	mu      sync.Mutex
	runs    []inventory.Inventory
	listErr error
	objects map[inventory.ID]map[string]uint64
	hold    chan struct{}
}

func (s *uiSource) List(context.Context) ([]inventory.Inventory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.runs), s.listErr
}

func (s *uiSource) Find(_ context.Context, src, id, run string) (inventory.Inventory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.runs {
		if s.runs[i].SourceBucket == src && s.runs[i].Name == id && s.runs[i].Run == run {
			return s.runs[i], nil
		}
	}

	return inventory.Inventory{}, inventory.ErrRunNotFound
}

func (s *uiSource) Bucket() string { return "dest" }

func (s *uiSource) BuildWith(ctx context.Context, key inventory.CacheKey, _ string, progress events.ProgressFunc, _ *events.Bus) (string, error) {
	s.mu.Lock()
	hold := s.hold
	objects := s.objects[inventory.ID(key.SourceBucket+"/"+key.InventoryID+"/"+key.Run)]
	s.mu.Unlock()
	if progress != nil {
		progress(events.Progress{Stage: "building", Done: 1, Total: 2})
	}
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return "", fmt.Errorf("held build: %w", ctx.Err())
		}
	}

	return indexOf(s.t, objects), nil //nolint:contextcheck // builds synchronously, on the test's context
}

// addRun lists a run holding objects, by its "source/name/run" id.
func (s *uiSource) addRun(id inventory.ID, objects map[string]uint64) {
	s.t.Helper()
	p := id.Split()
	if !p.OK {
		s.t.Fatalf("bad run id %q", id)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runs = append(s.runs, inventory.Inventory{
		SourceBucket: p.Source, Name: p.Inventory, Run: p.Run,
		ManifestKey: string(id) + "/manifest.json", FileFormat: "CSV", FileCount: 1, TotalBytes: 100,
	})
	s.objects[id] = objects
}

func (s *uiSource) removeRun(id inventory.ID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runs = slices.DeleteFunc(s.runs, func(inv inventory.Inventory) bool { return inv.CompositeID() == id })
}

func (s *uiSource) failListing(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listErr = err
}

// holdBuilds makes builds wait until the returned func is called or the
// server shuts down.
func (s *uiSource) holdBuilds() func() {
	ch := make(chan struct{})
	s.mu.Lock()
	s.hold = ch
	s.mu.Unlock()

	return sync.OnceFunc(func() {
		s.mu.Lock()
		s.hold = nil
		s.mu.Unlock()
		close(ch)
	})
}

// uiServer is the real server over a uiSource, with a hook in front of
// every request.
type uiServer struct {
	*Server

	src *uiSource
	url string

	mu   sync.Mutex
	hook func(w http.ResponseWriter, r *http.Request) (handled bool)
	ts   *httptest.Server
}

// intercept runs hook before each request; returning true means it
// answered. Use it to delay, count, record or fail requests.
func (u *uiServer) intercept(hook func(w http.ResponseWriter, r *http.Request) bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.hook = hook
}

// load builds and loads a listed run, as a user's Load click does.
func (u *uiServer) load(id inventory.ID) {
	u.src.t.Helper()
	p := id.Split()
	inv, err := u.src.Find(u.src.t.Context(), p.Source, p.Inventory, p.Run)
	if err != nil {
		u.src.t.Fatal(err)
	}
	if err := u.discovery.Load(u.src.t.Context(), inv); err != nil {
		u.src.t.Fatal(err)
	}
}

// relist lists the source again, as the background refresher does.
func (u *uiServer) relist() { _ = u.discovery.Refresh(u.src.t.Context()) }

// newUIServer serves the UI with auto-load available and no runs listed.
func newUIServer(t *testing.T) *uiServer {
	t.Helper()
	cfg := Config{
		Logger: zerolog.Nop(), PriceTable: pricing.DefaultUSEast1Prices(), DB: testDB(t),
		MaxConcurrentJobs: 2, S3Source: "s3://dest/inventories/",
	}
	stores, err := newStores(cfg)
	if err != nil {
		t.Fatal(err)
	}
	renderer, err := templates.New()
	if err != nil {
		t.Fatal(err)
	}
	src := &uiSource{t: t, objects: map[inventory.ID]map[string]uint64{}}
	discovery := inventory.NewDiscovery(stores.catalog, inventory.WithBackend(src, src), inventory.WithOnListing(stores.jobBus.PublishListing))
	tracker := budget.New(0, 0, stores.catalog.LoadedBytes)
	h := handlers.New(stores.catalog, renderer, cfg.PriceTable,
		handlers.Deps{JobMgr: stores.jobs, JobStore: stores.jobStore, JobBus: stores.jobBus, Tracker: tracker},
		handlers.WithDiscovery(discovery), handlers.WithS3Source(cfg.S3Source),
		handlers.WithPolicies(cfg.Policies), handlers.WithAutoLoad(true),
	)
	u := &uiServer{src: src, Server: &Server{
		config: cfg, router: chi.NewRouter(), manager: stores.catalog, invStore: stores.inv,
		jobStore: stores.jobStore, jobMgr: stores.jobs, tracker: tracker, discovery: discovery, handlers: h,
	}}
	u.setupRoutes()
	u.ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.mu.Lock()
		hook := u.hook
		u.mu.Unlock()
		if hook != nil && hook(w, r) {
			return
		}
		u.router.ServeHTTP(w, r)
	}))
	u.url = u.ts.URL
	t.Cleanup(func() {
		u.ts.CloseClientConnections()
		u.ts.Close()
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = stores.jobs.Shutdown(ctx)
		_ = stores.catalog.Close()
	})

	return u
}

// chromePath is the browser the tests drive: $CHROME_PATH, or the newest
// headless shell Playwright downloaded; "" leaves the search for an
// installed Chrome or Chromium to chromedp.
func chromePath() string {
	if p := os.Getenv("CHROME_PATH"); p != "" {
		return p
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	found, _ := filepath.Glob(filepath.Join(home, ".cache", "ms-playwright", "chromium_headless_shell-*", "*", "chrome-headless-shell"))
	if len(found) == 0 {
		return ""
	}

	return slices.Max(found)
}

// tab is one browser tab. An uncaught exception in its page fails the
// test.
type tab struct {
	t   *testing.T
	ctx context.Context //nolint:containedctx // chromedp addresses a tab by its context

	mu   sync.Mutex
	errs []string
}

const (
	tabTimeout  = 60 * time.Second
	waitTimeout = 10 * time.Second
)

func newTab(t *testing.T) *tab {
	t.Helper()
	opts := append(slices.Clone(chromedp.DefaultExecAllocatorOptions[:]), chromedp.NoSandbox)
	if p := chromePath(); p != "" {
		opts = append(opts, chromedp.ExecPath(p))
	}
	allocCtx, cancelAlloc := chromedp.NewExecAllocator(context.WithoutCancel(t.Context()), opts...)
	t.Cleanup(cancelAlloc)
	browserCtx, cancelTab := chromedp.NewContext(allocCtx)
	t.Cleanup(cancelTab)
	tb := &tab{t: t}
	if err := chromedp.Listen(browserCtx, func(ev any) {
		if ex, ok := ev.(*runtime.EventExceptionThrown); ok {
			tb.mu.Lock()
			defer tb.mu.Unlock()
			tb.errs = append(tb.errs, fmt.Sprintf("%+v", ex.ExceptionDetails))
		}
	}); err != nil {
		t.Fatalf("start the browser (install Chrome or Chromium, or set CHROME_PATH): %v", err)
	}
	ctx, cancelTimeout := context.WithTimeout(browserCtx, tabTimeout)
	t.Cleanup(cancelTimeout)
	tb.ctx = ctx
	t.Cleanup(func() {
		tb.mu.Lock()
		defer tb.mu.Unlock()
		if len(tb.errs) > 0 {
			t.Errorf("uncaught exceptions in the page:\n%s", strings.Join(tb.errs, "\n"))
		}
	})
	tb.resize(1280, 900)

	return tb
}

func (tb *tab) do(actions ...chromedp.Action[chromedp.Void]) {
	tb.t.Helper()
	if err := chromedp.Do(tb.ctx, actions...); err != nil {
		tb.t.Fatal(err)
	}
}

// open loads url and waits for its scripts to have run.
func (tb *tab) open(url string) {
	tb.t.Helper()
	tb.do(chromedp.Navigate(url))
	tb.wait("document.readyState === 'complete' && !!window.htmx")
}

// runFirst runs script in every page before the page's own scripts.
func (tb *tab) runFirst(script string) {
	tb.t.Helper()
	tb.do(chromedp.Func(func(ctx context.Context, target *chromedp.Target) error {
		_, err := cdp.Call(ctx, target, page.AddScriptToEvaluateOnNewDocument, page.AddScriptToEvaluateOnNewDocumentParams{Source: script})

		return err //nolint:wrapcheck // do reports it
	}))
}

func (tb *tab) resize(width, height int64) {
	tb.t.Helper()
	tb.do(chromedp.EmulateViewport(width, height))
}

// swapped waits until htmx has wired up the content it last swapped in:
// it attaches the handlers a moment after the content shows.
func (tb *tab) swapped() {
	tb.t.Helper()
	tb.wait(`!document.querySelector('.htmx-added')`)
}

// click clicks the first element matching a CSS selector with real
// mouse events, scrolling it into view first.
func (tb *tab) click(selector string, opts ...chromedp.MouseOption) {
	tb.t.Helper()
	tb.swapped()
	nodes, err := chromedp.Run(tb.ctx, chromedp.Nodes(chromedp.CSS(selector)))
	if err != nil {
		tb.t.Fatalf("find %s: %v", selector, err)
	}
	tb.do(chromedp.MouseClickNode(nodes[0], opts...))
}

// press sends keys to the focused element; kb names the special ones.
func (tb *tab) press(keys string) {
	tb.t.Helper()
	tb.swapped()
	tb.do(chromedp.KeyEvent(keys))
}

// wait polls a JavaScript expression until it is truthy. It survives
// navigations.
func (tb *tab) wait(expr string) {
	tb.t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for {
		ok, err := chromedp.Run(tb.ctx, chromedp.Evaluate[bool]("!!("+expr+")"))
		if err == nil && ok {
			return
		}
		if time.Now().After(deadline) {
			tb.t.Fatalf("timed out waiting for %s (last error: %v)\npage at %s:\n%.2000s", expr, err,
				eval[string](tb, "location.href"), eval[string](tb, "document.body.innerText"))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// frames waits until the page has been laid out and painted.
func (tb *tab) frames() {
	tb.t.Helper()
	eval[bool](tb, `new Promise(r => requestAnimationFrame(() => requestAnimationFrame(() => r(true))))`)
}

// eval returns a JavaScript expression's value; a promise is awaited.
func eval[T any](tb *tab, expr string) T { //nolint:ireturn // T is a concrete JSON type at every call
	tb.t.Helper()
	out, err := chromedp.Run(tb.ctx, chromedp.Evaluate[T](expr, chromedp.EvalAwaitPromise))
	if err != nil {
		tb.t.Fatalf("evaluating %s: %v", expr, err)
	}

	return out
}
