package server

import (
	"errors"
	"net/http"
	"runtime/debug"
	"strings"

	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/rs/zerolog"
)

// staticAsset serves an embedded asset whose content hash is version.
// Pages link it as ?v=<version> (templates' assetURL); that URL's content
// never changes, so it is cached for good. Any other URL (bare, or naming
// another build's hash) revalidates against the ETag every time, so a
// deploy or rollback is seen at once and this build's content is never
// cached under another version's URL.
//
// A 304 carries the ETag and Cache-Control a 200 would (RFC 9110
// 15.4.5), so the browser's stored copy keeps the right lifetime.
func staticAsset(contentType string, content []byte, version string) http.HandlerFunc {
	etag := `W/"` + version + `"`

	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", etag)
		if r.URL.Query().Get("v") == version {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			w.Header().Set("Cache-Control", "no-cache")
		}
		if noneMatch(r.Header.Values("If-None-Match"), version) {
			w.WriteHeader(http.StatusNotModified)

			return
		}
		w.Header().Set("Content-Type", contentType)
		_, _ = w.Write(content)
	}
}

// noneMatch reports whether an If-None-Match field (each value a
// comma-separated list of entity tags, or "*") names the opaque tag
// version. It compares weakly, as If-None-Match requires: W/"x" and "x"
// are the same tag.
func noneMatch(fields []string, version string) bool {
	for _, f := range fields {
		for f != "" {
			f = strings.TrimLeft(f, " \t,")
			switch {
			case f == "":
				continue
			case f[0] == '*':
				return true
			case strings.HasPrefix(f, "W/"):
				f = f[2:]
			}
			if f == "" || f[0] != '"' {
				break
			}
			end := strings.IndexByte(f[1:], '"')
			if end < 0 {
				break
			}
			if f[1:1+end] == version {
				return true
			}
			f = f[end+2:]
		}
	}

	return false
}

// healthz is the liveness probe: independent of S3, discovery and
// inventory state, so container orchestrators can tell the process is
// up.
func healthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// recoverer answers a panic with answer (a JSON 500 under /api, the
// error page on pages), logged with its stack; the global Recoverer
// answers the rest with an empty one.
func recoverer(answer http.HandlerFunc) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer answerPanic(w, r, answer)
			next.ServeHTTP(w, r)
		})
	}
}

// answerPanic is recoverer's deferred recovery. It re-raises
// http.ErrAbortHandler, so that response is still aborted.
func answerPanic(w http.ResponseWriter, r *http.Request, answer http.HandlerFunc) {
	rvr := recover()
	if rvr == nil {
		return
	}
	if err, ok := rvr.(error); ok && errors.Is(err, http.ErrAbortHandler) {
		panic(rvr)
	}
	zerolog.Ctx(r.Context()).Error().Interface("panic", rvr).Bytes("stack", debug.Stack()).Msg("handler panicked")
	answer(w, r)
}

func apiInternalError(w http.ResponseWriter, _ *http.Request) {
	handlers.WriteJSONError(w, http.StatusInternalServerError, "internal server error")
}

// apiNotFound answers a path under /api that no route serves, as JSON
// like every /api answer.
func apiNotFound(w http.ResponseWriter, _ *http.Request) {
	handlers.WriteJSONError(w, http.StatusNotFound, "no such API route")
}

// apiMethodNotAllowed answers a path under /api that a route serves for
// other methods, as JSON. A custom chi handler isn't given the methods
// the route allows, so they are found again for the Allow header RFC
// 9110 requires on a 405.
func apiMethodNotAllowed(w http.ResponseWriter, r *http.Request) {
	path := r.URL.RawPath
	if path == "" {
		path = r.URL.Path
	}
	routes := chi.RouteContext(r.Context()).Routes
	for _, m := range [...]string{
		http.MethodGet, http.MethodPost, http.MethodPut,
		http.MethodPatch, http.MethodDelete, http.MethodOptions,
	} {
		if routes.Match(chi.NewRouteContext(), m, path) {
			w.Header().Add("Allow", m)
			if m == http.MethodGet {
				w.Header().Add("Allow", http.MethodHead)
			}
		}
	}
	handlers.WriteJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
}

// setupRoutes configures all HTTP routes: every route under the base
// path, and /healthz at the root as well, so a load balancer's health
// check needs no prefix.
func (s *Server) setupRoutes() {
	r := s.router

	// Global middleware. RequestID must come first so the request_id is
	// in ctx before hlog reads it. hlog provides the request-scoped
	// logger + access log; Recoverer goes BEFORE the access log so a
	// recovered panic still results in an access-log line. sameOrigin
	// blocks cross-origin mutating browser requests (CSRF).
	r.Use(middleware.RequestID)
	r.Use(clientIPMiddleware(s.config.TrustedProxies))
	r.Use(middleware.Recoverer)
	for _, mw := range hlogChain(s.config.Logger) {
		r.Use(mw)
	}
	r.Use(securityHeaders)
	r.Use(allowedHostsMiddleware(s.config.AllowedHosts, s.base))
	r.Use(sameOriginMiddleware(s.base.Path("/api/")))
	r.Use(middleware.Compress(gzipLevel, compressibleTypes...))
	r.Use(headAsGet)

	r.Get("/healthz", healthz)
	if s.base == "" {
		s.appRoutes(r)

		return
	}
	r.Route(string(s.base), func(r chi.Router) {
		r.Get("/healthz", healthz)
		s.appRoutes(r)
	})
}

// appRoutes registers the UI, API, static and metrics routes on r.
func (s *Server) appRoutes(r chi.Router) {
	// Embedded CSS and scripts; see staticAsset for caching.
	r.Get("/static/tailwind.css", staticAsset("text/css; charset=utf-8", templates.TailwindCSS(), templates.AssetVersion("tailwind.css")))
	r.Get("/static/help.js", staticAsset("application/javascript; charset=utf-8", templates.HelpJS(), templates.AssetVersion("help.js")))
	r.Get("/static/levels.js", staticAsset("application/javascript; charset=utf-8", templates.LevelsJS(), templates.AssetVersion("levels.js")))
	r.Get("/static/live.js", staticAsset("application/javascript; charset=utf-8", templates.LiveJS(), templates.AssetVersion("live.js")))
	r.Get("/static/htmx.min.js", staticAsset("application/javascript; charset=utf-8", templates.HtmxJS(), templates.AssetVersion("htmx.min.js")))

	// HTML pages
	r.NotFound(s.handlers.NotFoundPage)
	r.Group(func(r chi.Router) {
		r.Use(recoverer(s.handlers.InternalErrorPage))
		r.Get("/", s.handlers.Dashboard)
		r.Get("/inventories", s.handlers.InventoriesPage)
		r.Get("/browse", s.handlers.BrowsePage)
		r.Get("/compare", s.handlers.ComparePage)
		r.Get("/help", s.handlers.HelpPage)
	})

	// HTMX partials. The mutating routes answer without a body; the page
	// then refreshes the runs it shows. The Browse page
	// itself content-negotiates via the HX-Request header rather than
	// living at a separate /partials/ URL.
	r.Get("/partials/browse/direct", s.handlers.BrowseDirectPartial)
	r.Get("/partials/notifications", s.handlers.NotificationsPartial)
	// Discovery-dependent partials. The group-scoped middleware
	// short-circuits with 503 when neither --s3-source nor
	// --index-source is configured, so every route in here can assume
	// Enabled() == true.
	r.Group(func(r chi.Router) {
		r.Use(requireDiscoveryMiddleware(s.handlers.DiscoveryEnabled))
		r.Get("/partials/runs/{src}/{name}", s.handlers.RunGroupPartial)
		r.Post("/partials/discovered/{src}/{id}/{run}/load", s.handlers.LoadDiscoveredRun)
		r.Post("/partials/discovered/{src}/{id}/{run}/unload", s.handlers.UnloadDiscoveredRun)
		r.Post("/partials/discovered/{src}/{id}/{run}/pin", s.handlers.PinDiscoveredRun)
		r.Get("/partials/drawer/{src}/{id}/{run}", s.handlers.RunDrawer)
		r.Get("/partials/drawer-close", s.handlers.RunDrawerClose)
	})

	// API routes
	r.Route("/api", func(r chi.Router) {
		r.Use(recoverer(apiInternalError))
		r.NotFound(apiNotFound)
		r.MethodNotAllowed(apiMethodNotAllowed)

		// Job stream — SSE, one event per job state change.
		r.Get("/jobs/stream", s.handlers.JobsStream)
		r.Post("/jobs/{id}/cancel", s.handlers.CancelJob)
		r.Post("/jobs/{id}/retry", s.handlers.RetryJob)

		// Inventory state (loaded/unloaded view). The POST endpoint is
		// not surfaced in the UI; kept for tests and direct-path callers.
		r.Post("/inventories", s.handlers.RegisterInventoryAPI)
		r.Get("/inventories/{id}", s.handlers.GetInventoryAPI)
		r.Post("/inventories/{id}/load", s.handlers.LoadInventoryAPI)
		r.Post("/inventories/{id}/unload", s.handlers.UnloadInventoryAPI)
		r.Delete("/inventories/{id}", s.handlers.DeleteInventoryAPI)

		// Read-only JSON forms of the UI features. Cleaner shape for
		// scripting — raw numbers, no Tailwind classes — and one round
		// trip per page-equivalent view.
		r.Get("/configurations", s.handlers.ListConfigurationsAPI)
		r.Get("/browse", s.handlers.BrowseLevelAPI)
		r.Get("/compare", s.handlers.CompareLevelAPI)
		r.With(s.handlers.MetricsMiddleware("space")).Get("/space", s.handlers.SpaceAPI)
		r.With(s.handlers.MetricsMiddleware("changes")).Get("/changes", s.handlers.ChangesAPI)

		// Auto-load + disk-budget controls.
		r.Post("/configurations/{src}/{name}/auto-load", s.handlers.SetAutoLoadConfigAPI)
		r.Post("/indexes/refresh", s.refreshIndexes)
		r.Post("/inventories/{id}/pin", s.handlers.SetPinAPI)
		r.Get("/disk-budget", s.handlers.DiskBudgetAPI)
		r.Get("/notifications", s.handlers.NotificationsAPI)

		// Discovery — read-only listing. Mutating operations live on
		// the /partials/discovered/* routes and answer without a body.
		r.Get("/discovered", s.handlers.ListDiscoveredAPI)

		// Stats queries — instrumented so dashboards see request rate
		// and latency per route.
		r.With(s.handlers.MetricsMiddleware("stats")).Get("/stats", s.handlers.GetStatsAPI)
		r.With(s.handlers.MetricsMiddleware("stats")).Get("/inventories/{id}/stats", s.handlers.GetInventoryStatsAPI)
		r.With(s.handlers.MetricsMiddleware("descendants")).Get("/inventories/{id}/descendants", s.handlers.GetDescendantsAPI)

		// Top-N by metric. Both /api/top (id in query) and
		// /api/inventories/{id}/top (id in path) work the same way.
		r.With(s.handlers.MetricsMiddleware("top")).Get("/top", s.handlers.GetTopAPI)
		r.With(s.handlers.MetricsMiddleware("top")).Get("/inventories/{id}/top", s.handlers.GetTopAPI)

		// Batch multi-prefix lookup. POST body carries the prefix list.
		r.With(s.handlers.MetricsMiddleware("stats_batch")).Post("/inventories/{id}/stats:batch", s.handlers.PostBatchStatsAPI)
	})

	// /metrics is always mounted on the main listener.
	r.Get("/metrics", s.handlers.MetricsHandler)
}
