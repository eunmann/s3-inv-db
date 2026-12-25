package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"time"

	"github.com/eunmann/s3-inv-db/internal/autoload"
	"github.com/eunmann/s3-inv-db/internal/budget"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/internal/loadcontrol"
	"github.com/eunmann/s3-inv-db/internal/loader"
	"github.com/eunmann/s3-inv-db/internal/s3disco"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexstore"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/eunmann/s3-inv-db/pkg/s3fetch"
	"github.com/go-chi/chi/v5"
	"github.com/rs/zerolog"
)

// Config holds server configuration.
type Config struct {
	Addr       string
	Logger     zerolog.Logger
	PriceTable pricing.PriceTable
	// S3Source is the s3:// URI under which inventories are discovered.
	// When empty, the discovery API returns an empty list and the
	// /api/discovered routes still work (just with nothing to show).
	S3Source string
	// IndexSource is the s3:// URI builds publish indexes under
	// (s3-inv-db build --out s3://...). When set, a load downloads the
	// run's published index if there is one. Without S3Source, the
	// server lists runs from here and never builds in-process.
	IndexSource string
	// CacheDir is the local directory where built indexes are written.
	// Required when S3Source or IndexSource is set.
	CacheDir string
	// DB is the shared SQLite handle for domain Stores. Each domain
	// (inventory, jobs) constructs its Store from this.
	DB *sql.DB

	// AutoLoad and friends govern the background poller and budget
	// gate. When AutoLoad is true, MaxIndexDisk must be > 0.
	AutoLoad           bool
	PollInterval       time.Duration
	MaxIndexDisk       uint64
	IndexHeadroomBytes uint64
	MaxConcurrentJobs  int
	// Policies say which configurations AutoLoad loads, and how many
	// runs of each stay loaded.
	Policies inventory.Policies

	// DiscoveryRefreshInterval governs how often the background
	// discovery refresher rebuilds the cached snapshot the HTTP
	// handlers serve. Zero means use DefaultDiscoveryRefreshInterval.
	DiscoveryRefreshInterval time.Duration

	// QueryBatchMax caps the number of prefixes accepted in one batch
	// stats request. Zero means use the handler default.
	QueryBatchMax int

	// LevelCacheBytes is the level-order cache's budget; zero turns it
	// off.
	LevelCacheBytes int64

	// TrustedProxies are the reverse proxies whose X-Forwarded-For
	// entries determine the client IP. Empty: the TCP peer is the client.
	TrustedProxies []netip.Prefix

	// AllowedHosts are the host names (appconfig.ParseHosts) requests may
	// name in Host. Empty: any.
	AllowedHosts []string

	// Crashed says the previous server on CacheDir died without being told
	// to stop: a build it was running counts as a failed load.
	Crashed bool

	// BasePath is the URL prefix every route is served under, such as
	// "/admin/inventory" behind a reverse proxy; "" serves at the root.
	// /healthz also answers at the root. New refuses a value
	// templates.ParseBasePath rejects.
	BasePath string
}

// DefaultDiscoveryRefreshInterval is the fallback cadence for the
// discovery snapshot refresher. The pages read the snapshot,
// so this value sets the page-load freshness ceiling.
const DefaultDiscoveryRefreshInterval = time.Minute

// Server is the HTTP server.
type Server struct {
	config     Config
	base       templates.BasePath
	router     *chi.Mux
	manager    *inventory.Catalog
	invStore   *inventory.Store
	jobStore   *jobs.Store
	jobMgr     *jobs.Scheduler
	bldr       *loader.Loader
	tracker    *budget.Tracker
	gate       *loadcontrol.Gate
	autoloader *autoload.AutoLoader
	discovery  *inventory.Discovery
	handlers   *handlers.Handlers
	server     *http.Server
}

// New creates a new server. The ctx bounds any startup-time I/O the
// discovery wiring needs (the S3 client probe in particular).
func New(ctx context.Context, cfg Config) (*Server, error) {
	if cfg.DB == nil {
		return nil, errNoDB
	}
	base, err := templates.ParseBasePath(cfg.BasePath)
	if err != nil {
		return nil, fmt.Errorf("base_path: %w", err)
	}
	stores, err := newStores(cfg)
	if err != nil {
		return nil, err
	}

	renderer, err := templates.New(templates.WithBasePath(base))
	if err != nil {
		return nil, fmt.Errorf("create renderer: %w", err)
	}

	var wiring *discoveryWiring
	if cfg.S3Source != "" || cfg.IndexSource != "" {
		w, err := newDiscoveryWiring(ctx, cfg)
		if err != nil {
			return nil, err
		}
		wiring = &w
	}
	tracker := budget.New(cfg.MaxIndexDisk, cfg.IndexHeadroomBytes, stores.catalog.LoadedBytes)
	planner := budget.NewPlanner(tracker, cfg.Policies)
	var gateOpts []loadcontrol.Option
	if wiring != nil {
		gateOpts = append(gateOpts, loadcontrol.WithDiskFree(wiring.Loader.DiskFree))
		stores.catalog.SetIndexRemover(cacheRemover(wiring.Loader))
	}
	gate := loadcontrol.New(stores.catalog, tracker, planner, gateOpts...)
	discovery, bldr := newDiscovery(cfg, stores, gate, wiring)

	h := handlers.New(
		stores.catalog, renderer, cfg.PriceTable,
		handlers.Deps{
			JobMgr:   stores.jobs,
			JobStore: stores.jobStore,
			JobBus:   stores.jobBus,
			Tracker:  tracker,
		},
		buildHandlerOptions(cfg, discovery)...,
	)
	cfg.Logger.Info().Int64("level_cache_bytes", h.LevelCacheBytes()).Msg("level cache configured")

	s := &Server{
		config:     cfg,
		base:       base,
		router:     chi.NewRouter(),
		manager:    stores.catalog,
		invStore:   stores.inv,
		jobStore:   stores.jobStore,
		jobMgr:     stores.jobs,
		bldr:       bldr,
		tracker:    tracker,
		gate:       gate,
		autoloader: newAutoLoader(cfg, discovery, stores),
		discovery:  discovery,
		handlers:   h,
	}

	s.setupRoutes()
	// Startup-time recovery/backfill should complete even if the caller's
	// ctx is later cancelled — context.WithoutCancel inherits any
	// values (logger, request id) but drops cancellation.
	startupCtx := context.WithoutCancel(ctx)
	s.restore(startupCtx, cfg.Logger)
	s.backfillIndexSizes(startupCtx, cfg.Logger)

	return s, nil
}

// serverStores bundles the persistence-backed singletons New constructs
// from cfg.DB. Pulled out so New stays readable and the wiring is
// testable in isolation.
type serverStores struct {
	inv      *inventory.Store
	ratios   *inventory.RatioStore
	jobStore *jobs.Store
	jobBus   *jobs.Bus
	jobs     *jobs.Scheduler
	catalog  *inventory.Catalog
}

func newStores(cfg Config) (serverStores, error) {
	invStore, err := inventory.NewStore(cfg.DB)
	if err != nil {
		return serverStores{}, fmt.Errorf("inventory store: %w", err)
	}
	jobStore := jobs.NewStore(cfg.DB)
	jobBus := jobs.NewBus(jobBusMaxPending)
	catalog := inventory.NewCatalog(invStore)
	// Catalog changes made outside a job (eviction, unload, restore)
	// reach the UI's live stream the same way job progress does.
	catalog.SetOnChange(jobBus.PublishInventory)

	return serverStores{
		inv:      invStore,
		ratios:   inventory.NewRatioStore(cfg.DB),
		jobStore: jobStore,
		jobBus:   jobBus,
		jobs:     jobs.NewScheduler(jobStore, jobBus, jobs.WithLogger(cfg.Logger), jobs.WithMaxConcurrency(cfg.MaxConcurrentJobs)),
		catalog:  catalog,
	}, nil
}

// cacheRemover deletes a run's cache dir. An inventory registered from a
// local path has none and keeps its directory.
func cacheRemover(l *loader.Loader) func(inventory.ID) error {
	return func(id inventory.ID) error {
		p := id.Split()
		if !p.OK {
			return nil
		}
		if err := l.RemoveCache(inventory.CacheKey{SourceBucket: p.Source, InventoryID: p.Inventory, Run: p.Run}); err != nil {
			return fmt.Errorf("remove cache: %w", err)
		}

		return nil
	}
}

// newDiscovery wires the S3-side of the server. Returns a disabled
// Discovery (and nil loader) when neither --s3-source nor --index-source
// is set.
func newDiscovery(cfg Config, stores serverStores, gate *loadcontrol.Gate, wiring *discoveryWiring) (*inventory.Discovery, *loader.Loader) {
	if wiring == nil {
		return inventory.NewDiscovery(stores.catalog), nil
	}
	sizer := loadcontrol.NewManifestSizer(wiring.Client)
	size := sizer.InventorySize
	if wiring.IndexesOnly {
		// A published index's manifest gives its exact size.
		size = sizer.IndexSize
	}
	disc := inventory.NewDiscovery(stores.catalog,
		inventory.WithBackend(wiring.Discoverer, wiring.Loader),
		inventory.WithGate(gate.Load, size),
		inventory.WithFit(gate.Fit),
		inventory.WithIndexRatios(stores.ratios),
		inventory.WithOnListing(stores.jobBus.PublishListing),
	)
	cfg.Logger.Info().
		Str("s3_source", cfg.S3Source).
		Str("index_source", cfg.IndexSource).
		Str("cache_dir", cfg.CacheDir).
		Uint64("max_index_disk_bytes", cfg.MaxIndexDisk).
		Msg("discovery + budget configured")

	return disc, wiring.Loader
}

func buildHandlerOptions(cfg Config, discovery *inventory.Discovery) []handlers.Option {
	hopts := []handlers.Option{
		handlers.WithDiscovery(discovery),
	}
	addIf := func(cond bool, opts ...handlers.Option) {
		if cond {
			hopts = append(hopts, opts...)
		}
	}
	addIf(cfg.discoveryRoot() != "", handlers.WithS3Source(cfg.discoveryRoot()))
	addIf(cfg.QueryBatchMax > 0, handlers.WithQueryBatchMax(cfg.QueryBatchMax))
	hopts = append(hopts,
		handlers.WithLevelCacheBytes(cfg.LevelCacheBytes),
		handlers.WithPolicies(cfg.Policies),
		handlers.WithAutoLoad(cfg.AutoLoad && discovery.Enabled()))

	return hopts
}

func newAutoLoader(cfg Config, discovery *inventory.Discovery, stores serverStores) *autoload.AutoLoader {
	if !cfg.AutoLoad || !discovery.Enabled() {
		return nil
	}
	al := autoload.New(autoload.Config{
		PollInterval: cfg.PollInterval,
		Policies:     cfg.Policies,
	}, autoload.Deps{
		Discovery: discovery,
		Loader:    discovery.AutoLoadWith,
		Submitter: stores.jobs,
		History:   stores.jobStore,
		Manager:   stores.catalog,
	}, &cfg.Logger)
	cfg.Logger.Info().Msg("auto-loader configured")

	return al
}

// jobBusMaxPending bounds the distinct jobs and inventories one SSE
// subscriber may have unread changes for; past it the subscriber is
// disconnected and resynchronises. Far above the jobs and runs that
// change within one pacing interval.
const jobBusMaxPending = 1024

// backfillIndexSizes records the on-disk size of loaded inventories
// whose size was never measured (indexes from before sizes were
// persisted), so the budget tracker — which sums loaded sizes from the
// catalog — sees an accurate baseline after a restart.
func (s *Server) backfillIndexSizes(ctx context.Context, logger zerolog.Logger) {
	if s.bldr == nil {
		return
	}
	list := s.manager.List()
	for i := range list {
		info := &list[i]
		if info.State != inventory.StateLoaded || info.IndexBytes > 0 {
			continue
		}
		p := info.ID.Split()
		if !p.OK {
			continue
		}
		dir, err := s.bldr.CacheDirFor(inventory.CacheKey{
			SourceBucket: p.Source,
			InventoryID:  p.Inventory,
			Run:          p.Run,
		})
		if err != nil {
			logger.Warn().Stringer("id", info.ID).Err(err).Msg("resolve cache dir for backfill")

			continue
		}
		measured, err := inventory.MeasureDir(ctx, dir)
		if err != nil {
			logger.Warn().Stringer("id", info.ID).Err(err).Msg("backfill index size")

			continue
		}
		if err := s.manager.SetIndexBytes(ctx, info.ID, measured); err != nil {
			logger.Warn().Stringer("id", info.ID).Err(err).Msg("record backfilled index size")
		}
	}
}

// restore rebuilds the catalog from the previous process's state, then
// reconciles the cache root against it. Reconciling against a catalog
// that wasn't rebuilt would delete every loaded run's index, so a
// failed rebuild skips it.
func (s *Server) restore(ctx context.Context, logger zerolog.Logger) {
	if !s.recover(ctx, logger) {
		logger.Warn().Msg("catalog not restored; cache reconcile skipped")

		return
	}
	s.reconcileCache(logger)
}

// recover rehydrates the in-memory inventory.Catalog from invStore and
// marks any jobs left running/queued by the previous process as
// aborted. Inventories left in the parsing state — meaning a load was
// in flight when the previous process exited — get flipped to error so
// the UI shows a Retry. Best-effort: failures are logged; it reports
// whether the inventories could be read, i.e. whether the catalog
// reflects the store.
func (s *Server) recover(ctx context.Context, logger zerolog.Logger) bool {
	n, err := s.jobStore.MarkAborted(ctx, "server restart", jobs.StateQueued, jobs.StateRunning)
	if err != nil {
		logger.Error().Err(err).Msg("mark stale jobs aborted")
	} else if n > 0 {
		logger.Info().Int64("count", n).Msg("aborted stale jobs from previous run")
	}

	infos, err := s.invStore.List(ctx)
	if err != nil {
		logger.Error().Err(err).Msg("list inventories at startup")

		return false
	}
	for i := range infos {
		info := &infos[i]
		// Stale parsing → error so the row shows Retry instead of a
		// spinner that will never resolve.
		if info.State == inventory.StateLoading {
			info.State = inventory.StateError
			info.Error = "interrupted by server restart"
			if s.config.Crashed {
				info.Error = "the server was killed during this build"
				if s.loadsByItself(info, infos) {
					countCrashedBuild(info, time.Now())
				}
			}
		}
		indexDir := ""
		if info.State == inventory.StateLoaded && s.bldr != nil {
			// Older entries written before per-run cache layout had two
			// segments; treat those as un-hydratable so the user sees
			// the error and can rebuild.
			if p := info.ID.Split(); p.OK {
				dir, err := s.bldr.CacheDirFor(inventory.CacheKey{
					SourceBucket: p.Source,
					InventoryID:  p.Inventory,
					Run:          p.Run,
				})
				if err != nil {
					logger.Warn().Stringer("id", info.ID).Err(err).Msg("resolve cache dir for hydrate")
				}
				indexDir = dir
			}
		}
		if err := s.manager.Hydrate(ctx, *info, indexDir); err != nil {
			logger.Error().Err(err).Stringer("id", info.ID).Msg("hydrate inventory")

			continue
		}
		final, _ := s.manager.Get(info.ID)
		logger.Info().Stringer("id", final.ID).Str("state", string(final.State)).Msg("hydrated inventory")
		if info.State == inventory.StateLoaded && final.State != inventory.StateLoaded {
			logger.Warn().Stringer("id", final.ID).Str("reason", final.Error).Msg("a loaded run's index didn't open")
		}
		// Manager.Hydrate already mirrors to invStore (via SetStore),
		// so no explicit Upsert is required here — but for the
		// StateLoading→StateError flip we performed above the input,
		// Hydrate's mirror already wrote the corrected state.
	}

	if !s.config.Crashed {
		// The operator may have fixed what failed.
		s.manager.EndBackoffs(ctx)
	}

	return true
}

// loadsByItself reports whether the auto-loader would load the run info
// again, among the runs the server knows.
func (s *Server) loadsByItself(info *inventory.Info, known []inventory.Info) bool {
	config := info.ID.ConfigID()
	policy := s.config.Policies.For(config)
	if !s.config.AutoLoad || !policy.AutoLoad || !info.UserUnloadedAt.IsZero() {
		return false
	}
	var newer uint32
	for i := range known {
		if known[i].ID.ConfigID() == config && known[i].ID > info.ID {
			newer++
		}
	}

	return newer < policy.Keep
}

// countCrashedBuild counts the build a server died in as a failed load,
// so one that runs it out of memory doesn't take it down at every start.
func countCrashedBuild(info *inventory.Info, now time.Time) {
	info.AutoLoadBackoffUntil = autoload.RetryAt(info, now)
	info.LastAutoLoadFailedAt = now
	info.AutoLoadFailureCount++
}

// reconcileCache removes, after recover, the cache directories of runs
// that aren't loaded and the leftovers of killed builds, so disk use
// matches what the budget counts. See loader.Reconcile for what it may
// remove. Best-effort: failures are logged.
func (s *Server) reconcileCache(logger zerolog.Logger) {
	if s.bldr == nil {
		return
	}
	removed, err := s.bldr.Reconcile(&logger, func(key inventory.CacheKey) bool {
		info, ok := s.manager.Get(inventory.ID(key.SourceBucket + "/" + key.InventoryID + "/" + key.Run))

		return ok && info.State == inventory.StateLoaded
	})
	if err != nil {
		logger.Error().Err(err).Msg("reconcile cache dir")
	}
	for _, dir := range removed {
		logger.Info().Str("dir", dir).Msg("removed cache of a run that isn't loaded")
	}
}

var (
	errEmptyCacheDir = errors.New("CacheDir is required when S3Source or IndexSource is set")
	errNoDB          = errors.New("server.Config.DB is required")
)

// s3StartupTimeout caps how long s3fetch.NewClient may spend doing
// region/STS probes during server startup. 30s is generous enough for
// a real network round-trip and tight enough that a misconfigured
// endpoint fails fast.
const s3StartupTimeout = 30 * time.Second

// HTTP server timeouts. WriteTimeout is intentionally omitted: SSE
// endpoints (/api/jobs/stream) stream indefinitely. Slow-loris is
// blocked by ReadHeaderTimeout + ReadTimeout instead.
const (
	readHeaderTimeout    = 10 * time.Second
	readTimeout          = 30 * time.Second
	idleTimeout          = 60 * time.Second
	maxHeaderBytes       = 1 << 20 // 1 MiB
	shutdownDrainTimeout = 10 * time.Second
	resourceDrainTimeout = 5 * time.Second
)

// discoveryWiring bundles the three values newDiscoveryWiring builds so
// callers don't end up with a 4-arity return that invites `_, _, _, err`.
type discoveryWiring struct {
	Discoverer *s3disco.Discoverer
	Loader     *loader.Loader
	Client     *s3fetch.Client
	// IndexesOnly is set when the server lists published indexes
	// (IndexSource without S3Source): a run's discovered size is its
	// index size, not its inventory's.
	IndexesOnly bool
}

// discoveryRoot is the s3:// URI discovery lists runs under: the
// inventories, or the published indexes when only index_source is set.
func (c Config) discoveryRoot() string {
	if c.S3Source != "" {
		return c.S3Source
	}

	return c.IndexSource
}

// newDiscoveryWiring constructs the S3 client, discoverer, and loader
// for a server configured with --s3-source or --index-source.
// Extracted from New so the happy path stays readable and so the
// wiring is testable in isolation.
func newDiscoveryWiring(ctx context.Context, cfg Config) (discoveryWiring, error) {
	if cfg.CacheDir == "" {
		return discoveryWiring{}, errEmptyCacheDir
	}
	probeCtx, cancel := context.WithTimeout(ctx, s3StartupTimeout)
	defer cancel()
	s3Client, err := s3fetch.NewClient(probeCtx)
	if err != nil {
		return discoveryWiring{}, fmt.Errorf("s3 client: %w", err)
	}
	indexesOnly := cfg.S3Source == ""
	root := cfg.discoveryRoot()
	disco, err := s3disco.NewFromS3URI(s3Client.Raw(), root)
	if err != nil {
		return discoveryWiring{}, fmt.Errorf("discovery from %q: %w", root, err)
	}
	if indexesOnly {
		disco.ListIndexes()
	}
	var loaderOpts []loader.Option
	if cfg.IndexSource != "" {
		src, err := s3fetch.ParseS3URI(cfg.IndexSource)
		if err != nil {
			return discoveryWiring{}, fmt.Errorf("index source %q: %w", cfg.IndexSource, err)
		}
		loaderOpts = append(loaderOpts, loader.WithIndexSource(indexstore.New(s3Client.Raw(), src.Bucket), src.Key, !indexesOnly))
	}
	if err := os.MkdirAll(cfg.CacheDir, format.DirPerm); err != nil {
		return discoveryWiring{}, fmt.Errorf("ensure cache dir %s: %w", cfg.CacheDir, err)
	}

	return discoveryWiring{
		Discoverer:  disco,
		Loader:      loader.New(cfg.CacheDir, s3Client, loaderOpts...),
		Client:      s3Client,
		IndexesOnly: indexesOnly,
	}, nil
}

// newHTTPServer builds the *http.Server with the project-wide timeout
// hardening. Extracted so tests can assert the timeout shape without
// racing against Run's goroutine assignment to s.server. Every request
// context derives from baseCtx, so cancelling it is how long-lived
// handlers (SSE) learn about shutdown: http.Server.Shutdown waits for
// them but never cancels their contexts.
func (s *Server) newHTTPServer(baseCtx context.Context) *http.Server {
	return &http.Server{
		Addr:              s.config.Addr,
		Handler:           s.router,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
	}
}

// Run starts the HTTP server and blocks until the context is cancelled.
func (s *Server) Run(ctx context.Context) error {
	baseCtx, cancelRequests := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelRequests()
	s.server = s.newHTTPServer(baseCtx)

	// On every exit path: cancel in-flight jobs (so goroutines don't
	// outlive the DB they write to), then close the inventory manager
	// so mmaps and file handles are released. The shutdown context is
	// detached from ctx — if ctx is already cancelled (the usual
	// shutdown trigger), we still need a few seconds to drain workers.
	defer s.shutdownResources(ctx)

	if s.discovery.Enabled() {
		s.discovery.Start(ctx, s.discoveryRefreshInterval(), &s.config.Logger)
	}
	if s.autoloader != nil {
		s.autoloader.Start(ctx)
	}
	stopPruner := s.startJobPruner(ctx)
	defer stopPruner()

	errChan := make(chan error, 1)
	go func() {
		s.config.Logger.Info().Str("addr", s.config.Addr).Msg("starting HTTP server")
		if err := s.server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errChan <- err
		}
		close(errChan)
	}()
	// Restored indexes already serve (restore opened them without
	// reading them in); warm them while requests are answered. It stops
	// between indexes once ctx ends.
	go s.manager.PrefaultRestored(ctx)

	select {
	case <-ctx.Done():
		s.config.Logger.Info().Msg("shutting down HTTP server")
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownDrainTimeout)
		defer cancel()

		cancelRequests()
		if err := s.server.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shutdown: %w", err)
		}

		return nil

	case err := <-errChan:
		return err
	}
}

// jobPruneInterval is how often Run trims the jobs table after the
// startup pass.
const jobPruneInterval = 24 * time.Hour

// startJobPruner prunes job history inline, then every
// jobPruneInterval until ctx is cancelled or the returned stop func is
// called. Stop waits for the goroutine so no prune outlives the DB.
func (s *Server) startJobPruner(ctx context.Context) func() {
	s.pruneJobs(ctx)
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(jobPruneInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.pruneJobs(ctx)
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
}

func (s *Server) pruneJobs(ctx context.Context) {
	n, err := s.jobStore.PruneTerminal(ctx, time.Now().Add(-jobs.RetentionWindow), jobs.RetentionKeepPerInventory)
	if err != nil {
		if ctx.Err() == nil {
			s.config.Logger.Error().Err(err).Msg("prune job history")
		}

		return
	}
	if n > 0 {
		s.config.Logger.Info().Int64("count", n).Msg("pruned job history")
	}
}

// shutdownResources cancels live jobs (waiting up to 5s) and closes
// the inventory manager. Called from Run's defer.
//
// Context handling: the parent ctx is typically the one whose
// cancellation triggered this exit. To drain workers even after the
// run ctx has been cancelled, the shutdown ctx is rooted at
// context.WithoutCancel(parent) so any values (logger, request id)
// the parent carries are inherited while cancellation is dropped.
func (s *Server) shutdownResources(ctx context.Context) {
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), resourceDrainTimeout)
	defer cancel()
	if s.autoloader != nil {
		s.autoloader.Stop()
	}
	s.discovery.Stop()
	if err := s.jobMgr.Shutdown(shutdownCtx); err != nil {
		s.config.Logger.Error().Err(err).Msg("shutdown job manager")
	}
	if err := s.manager.Close(); err != nil { //nolint:contextcheck // its last writes must land, whatever ctx says
		s.config.Logger.Error().Err(err).Msg("close inventory manager")
	}
}

// Router returns the underlying chi router for mounting or for tests
// that drive handlers via httptest. Returns *chi.Mux (the concrete
// type) rather than chi.Router (the interface) so ireturn stays
// happy; callers can still treat it as a chi.Router/http.Handler.
func (s *Server) Router() *chi.Mux {
	return s.router
}

func (s *Server) discoveryRefreshInterval() time.Duration {
	if s.config.DiscoveryRefreshInterval > 0 {
		return s.config.DiscoveryRefreshInterval
	}

	return DefaultDiscoveryRefreshInterval
}
