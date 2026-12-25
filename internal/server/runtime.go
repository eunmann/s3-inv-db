package server

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"path/filepath"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/migrate"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/rs/zerolog"
)

// ErrAutoLoadWithoutBudget is returned by Bootstrap when AutoLoad is
// asked for without --max-index-disk: loading every new run would fill
// the disk.
var ErrAutoLoadWithoutBudget = errors.New("--auto-load requires --max-index-disk")

// RuntimeOptions is the binary-level configuration the server entry
// point parses from flags/env. Separated from Config so the orchestration
// of "load price table, open state db, build Config, run" can live in
// one place that's testable independently of the main goroutine.
type RuntimeOptions struct {
	Addr     string
	S3Source string
	// IndexSource is where builds publish indexes; see Config.IndexSource.
	IndexSource string
	CacheDir    string

	// PriceTablePath, when empty, falls back to
	// pricing.DefaultUSEast1Prices.
	PriceTablePath string

	// AutoLoad loads the newest runs of every inventory by themselves,
	// except those InventoryConfigs turns off. Nil means on when
	// MaxIndexDisk is set; true needs MaxIndexDisk.
	AutoLoad *bool

	// PollInterval governs how often the auto-loader hits S3 for new
	// runs. Default 15m.
	PollInterval time.Duration

	// MaxIndexDisk caps the on-disk index footprint in bytes, for manual
	// and automatic loads alike.
	MaxIndexDisk uint64

	// IndexHeadroomBytes is reserved unused space inside MaxIndexDisk so
	// a load that exceeds its estimate has room to grow. Derived from
	// MaxIndexDisk by the binary entry point (20% of the cap).
	IndexHeadroomBytes uint64

	// MaxConcurrentJobs caps how many jobs (auto-loads and manual
	// builds) run at once; the rest queue. Default 1.
	MaxConcurrentJobs int

	// AutoLoadRetentionDefault is how many runs of a configuration stay
	// loaded when InventoryConfigs doesn't say. Default 2.
	AutoLoadRetentionDefault uint32

	// DiscoveryRefreshInterval governs how often the background
	// discovery refresher updates the cached snapshot HTTP handlers
	// serve. Zero falls back to the server's default (1 minute).
	DiscoveryRefreshInterval time.Duration

	// QueryBatchMax caps the prefix count accepted by the batch stats
	// endpoint. Zero means use the handler default.
	QueryBatchMax int

	// LevelCacheBytes is the level-order cache's budget; zero turns it
	// off (see handlers.WithLevelCacheBytes).
	LevelCacheBytes int64

	// TrustedProxies are the reverse proxies whose X-Forwarded-For
	// entries determine the client IP. Empty: the TCP peer is the client.
	TrustedProxies []netip.Prefix

	// AllowedHosts are the host names (appconfig.ParseHosts) requests may
	// name in Host. Empty: any.
	AllowedHosts []string

	// BasePath is the URL prefix the server is served under; see
	// Config.BasePath.
	BasePath string

	// InventoryConfigs are the JSON config file's inventories[].
	InventoryConfigs []InventoryConfigEntry

	Logger zerolog.Logger
}

// InventoryConfigEntry mirrors the JSON config file's inventories[].
// Duplicated here so pkg/server doesn't import internal/appconfig. A nil
// AutoLoad means on, a zero RetentionCount the server's default.
type InventoryConfigEntry struct {
	AutoLoad       *bool
	Source         string
	Name           string
	RetentionCount uint32
}

// autoLoad reports whether new runs load by themselves.
func (o *RuntimeOptions) autoLoad() (bool, error) {
	switch {
	case o.AutoLoad == nil:
		return o.MaxIndexDisk > 0, nil
	case *o.AutoLoad && o.MaxIndexDisk == 0:
		return false, ErrAutoLoadWithoutBudget
	default:
		return *o.AutoLoad, nil
	}
}

// policies returns what auto-load does with each configuration. A later
// entry for the same configuration wins.
func (o *RuntimeOptions) policies() inventory.Policies {
	out := inventory.Policies{
		Default:  inventory.Policy{AutoLoad: true, Keep: o.AutoLoadRetentionDefault},
		ByConfig: make(map[string]inventory.Policy, len(o.InventoryConfigs)),
	}
	for i := range o.InventoryConfigs {
		e := &o.InventoryConfigs[i]
		out.ByConfig[e.Source+"/"+e.Name] = inventory.Policy{AutoLoad: e.AutoLoad == nil || *e.AutoLoad, Keep: e.RetentionCount}
	}

	return out
}

// Bootstrap turns RuntimeOptions into a ready-to-Run server: it
// resolves the state DB path, opens the SQLite connection, loads the
// price table, and constructs Config + Server. It first locks the cache
// directory (ErrCacheDirInUse). Cancelling ctx tells the server to stop:
// dying without that counts as a crash at the next start. The returned cleanup closes the DB and
// releases the lock; callers must invoke it on exit.
//
// The error path closes any partially-initialised resources so the
// caller never leaks a half-open handle on failure.
func Bootstrap(ctx context.Context, opts RuntimeOptions) (*Server, func(), error) {
	autoLoad, err := opts.autoLoad()
	if err != nil {
		return nil, nil, err
	}
	priceTable, err := loadPriceTable(opts.PriceTablePath, opts.Logger)
	if err != nil {
		return nil, nil, err
	}

	// Before anything reads or changes what another server may be using.
	unlock := func() {}
	var lock *cacheLock // nil without a cache dir
	if opts.CacheDir != "" {
		if lock, err = lockCacheDir(opts.CacheDir, opts.Logger); err != nil {
			return nil, nil, err
		}
		unlock = func() {
			if err := lock.Close(); err != nil {
				opts.Logger.Error().Err(err).Msg("release cache dir lock")
			}
		}
	}

	// Empty means OpenStateDB opens an in-memory SQLite.
	dbPath := resolveStateDBPath(opts.CacheDir)
	// SQLite open + ping is fast and shouldn't be interrupted by a
	// caller cancelling startup — context.WithoutCancel preserves any
	// logger/value the parent carries while dropping cancellation.
	db, err := OpenStateDB(context.WithoutCancel(ctx), dbPath)
	if err != nil {
		unlock()

		return nil, nil, fmt.Errorf("open state db: %w", err)
	}
	opts.Logger.Info().Str("path", dbPath).Msg("opened state db")

	cleanup := func() {
		if cerr := db.Close(); cerr != nil {
			opts.Logger.Error().Err(cerr).Msg("close state db")
		}
		unlock()
	}

	if err := migrate.Apply(db); err != nil {
		cleanup()

		return nil, nil, fmt.Errorf("apply migrations: %w", err)
	}
	versionInfo, err := migrate.Version(db)
	if err != nil {
		cleanup()

		return nil, nil, fmt.Errorf("read schema version: %w", err)
	}
	opts.Logger.Info().Uint("schema_version", versionInfo.Version).Bool("dirty", versionInfo.Dirty).Msg("schema migrated")

	srv, err := New(ctx, Config{
		Addr:                     opts.Addr,
		Logger:                   opts.Logger,
		PriceTable:               priceTable,
		S3Source:                 opts.S3Source,
		IndexSource:              opts.IndexSource,
		CacheDir:                 opts.CacheDir,
		DB:                       db,
		AutoLoad:                 autoLoad,
		PollInterval:             opts.PollInterval,
		MaxIndexDisk:             opts.MaxIndexDisk,
		IndexHeadroomBytes:       opts.IndexHeadroomBytes,
		MaxConcurrentJobs:        opts.MaxConcurrentJobs,
		Policies:                 opts.policies(),
		DiscoveryRefreshInterval: opts.DiscoveryRefreshInterval,
		QueryBatchMax:            opts.QueryBatchMax,
		LevelCacheBytes:          opts.LevelCacheBytes,
		TrustedProxies:           opts.TrustedProxies,
		AllowedHosts:             opts.AllowedHosts,
		BasePath:                 opts.BasePath,
		Crashed:                  lock != nil && lock.crashed,
	})
	if err != nil {
		cleanup()

		return nil, nil, fmt.Errorf("create server: %w", err)
	}
	if lock == nil {
		return srv, cleanup, nil
	}
	if err := lock.markRunning(); err != nil {
		cleanup()

		return nil, nil, err
	}
	// At once, not after the drain: the server may be killed during it.
	stopMarking := context.AfterFunc(ctx, func() {
		if err := lock.markStopped(); err != nil {
			opts.Logger.Error().Err(err).Msg("note the shutdown")
		}
	})

	return srv, func() { stopMarking(); cleanup() }, nil
}

// BootstrapAndRun is the full happy-path of the binary, factored out so
// the main goroutine is just signal handling and exit-code reporting.
// The S3 client probe inside Bootstrap uses its own bounded context
// (see newDiscoveryWiring) so callers don't need to budget for it.
func BootstrapAndRun(ctx context.Context, opts RuntimeOptions) error {
	srv, cleanup, err := Bootstrap(ctx, opts)
	if err != nil {
		return err
	}
	defer cleanup()
	if err := srv.Run(ctx); err != nil {
		return fmt.Errorf("run server: %w", err)
	}

	return nil
}

func loadPriceTable(path string, logger zerolog.Logger) (pricing.PriceTable, error) {
	if path == "" {
		return pricing.DefaultUSEast1Prices(), nil
	}
	pt, err := pricing.LoadPriceTable(path)
	if err != nil {
		return pricing.PriceTable{}, fmt.Errorf("load price table %s: %w", path, err)
	}
	logger.Info().Str("path", path).Msg("loaded custom price table")

	return pt, nil
}

// resolveStateDBPath returns <cacheDir>/state.db, or empty when
// cacheDir is unset (in which case OpenStateDB falls back to in-memory).
func resolveStateDBPath(cacheDir string) string {
	if cacheDir == "" {
		return ""
	}

	return filepath.Join(cacheDir, "state.db")
}
