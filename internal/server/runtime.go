package server

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/migrate"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/rs/zerolog"
)

// ErrAutoLoadWithoutBudget is returned by Bootstrap when AutoLoad is
// enabled without --max-index-disk. Forcing operators to size the
// budget up front prevents an unbounded poller from filling the disk.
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

	// AutoLoad turns on the background poller that automatically loads
	// the newest run of every opted-in inventory configuration. When
	// true, MaxIndexDisk MUST be set — otherwise Bootstrap refuses to
	// start so the operator confronts the disk-budget decision before
	// the process discovers a billion-object inventory.
	AutoLoad bool

	// PollInterval governs how often the auto-loader hits S3 for new
	// runs. Default 15m.
	PollInterval time.Duration

	// MaxIndexDisk caps the on-disk index footprint in bytes, for manual
	// and automatic loads alike. Required when AutoLoad is true: auto-load
	// without a budget is refused to keep the configuration fail-fast.
	MaxIndexDisk uint64

	// IndexHeadroomBytes is reserved unused space inside MaxIndexDisk so
	// a load that exceeds its estimate has room to grow. Derived from
	// MaxIndexDisk by the binary entry point (20% of the cap).
	IndexHeadroomBytes uint64

	// MaxConcurrentJobs caps how many jobs (auto-loads and manual
	// builds) run at once; the rest queue. Default 1.
	MaxConcurrentJobs int

	// AutoLoadRetentionDefault is the retention a configuration gets
	// when it is stored without one: an inventories[] entry with no
	// retention_count, or a UI toggle on a new configuration. Default 2.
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

	// InventoryConfigs declares per-configuration auto-load + retention
	// settings to upsert at startup. Typically populated from the JSON
	// config file.
	InventoryConfigs []InventoryConfigEntry

	Logger zerolog.Logger
}

// InventoryConfigEntry mirrors the JSON config file's inventories[].
// Duplicated here so pkg/server doesn't import internal/appconfig. A nil
// AutoLoad and a zero RetentionCount are fields the file leaves to the
// UI.
type InventoryConfigEntry struct {
	AutoLoad       *bool
	Source         string
	Name           string
	RetentionCount uint32
}

// managedConfigs returns which settings the config file sets for each
// configuration it lists: those it applies at startup and the UI may
// not change. A later entry for the same configuration wins, as it does
// when the entries are applied.
func managedConfigs(entries []InventoryConfigEntry) inventory.ManagedConfigs {
	if len(entries) == 0 {
		return nil
	}
	out := make(inventory.ManagedConfigs, len(entries))
	for i := range entries {
		e := &entries[i]
		out[e.Source+"/"+e.Name] = inventory.ManagedFields{AutoLoad: e.AutoLoad != nil, Retention: e.RetentionCount > 0}
	}

	return out
}

// Bootstrap turns RuntimeOptions into a ready-to-Run server: it
// resolves the state DB path, opens the SQLite connection, loads the
// price table, and constructs Config + Server. The returned cleanup
// closes the DB; callers must invoke it on exit.
//
// The error path closes any partially-initialised resources so the
// caller never leaks a half-open handle on failure.
func Bootstrap(ctx context.Context, opts RuntimeOptions) (*Server, func(), error) {
	if opts.AutoLoad && opts.MaxIndexDisk == 0 {
		return nil, nil, ErrAutoLoadWithoutBudget
	}
	priceTable, err := loadPriceTable(opts.PriceTablePath, opts.Logger)
	if err != nil {
		return nil, nil, err
	}

	dbPath := resolveStateDBPath(opts.CacheDir)
	// Empty dbPath means OpenStateDB opens an in-memory SQLite — no
	// parent directory exists or needs to be created. Skipping the
	// mkdir keeps in-memory startup independent of the CWD.
	if dbPath != "" {
		if err := os.MkdirAll(filepath.Dir(dbPath), format.DirPerm); err != nil {
			return nil, nil, fmt.Errorf("ensure state-db parent dir: %w", err)
		}
	}
	// SQLite open + ping is fast and shouldn't be interrupted by a
	// caller cancelling startup — context.WithoutCancel preserves any
	// logger/value the parent carries while dropping cancellation.
	db, err := OpenStateDB(context.WithoutCancel(ctx), dbPath)
	if err != nil {
		return nil, nil, fmt.Errorf("open state db: %w", err)
	}
	opts.Logger.Info().Str("path", dbPath).Msg("opened state db")

	cleanup := func() {
		if cerr := db.Close(); cerr != nil {
			opts.Logger.Error().Err(cerr).Msg("close state db")
		}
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
		AutoLoad:                 opts.AutoLoad,
		PollInterval:             opts.PollInterval,
		MaxIndexDisk:             opts.MaxIndexDisk,
		IndexHeadroomBytes:       opts.IndexHeadroomBytes,
		MaxConcurrentJobs:        opts.MaxConcurrentJobs,
		AutoLoadRetentionDefault: opts.AutoLoadRetentionDefault,
		DiscoveryRefreshInterval: opts.DiscoveryRefreshInterval,
		QueryBatchMax:            opts.QueryBatchMax,
		LevelCacheBytes:          opts.LevelCacheBytes,
		ManagedConfigs:           managedConfigs(opts.InventoryConfigs),
		TrustedProxies:           opts.TrustedProxies,
		AllowedHosts:             opts.AllowedHosts,
		BasePath:                 opts.BasePath,
	})
	if err != nil {
		cleanup()

		return nil, nil, fmt.Errorf("create server: %w", err)
	}
	if err := applyInventoryConfigs(ctx, srv.configStore, opts.InventoryConfigs); err != nil {
		cleanup()

		return nil, nil, fmt.Errorf("apply inventory configs: %w", err)
	}

	return srv, cleanup, nil
}

func applyInventoryConfigs(ctx context.Context, store *inventory.ConfigStore, entries []InventoryConfigEntry) error {
	if store == nil || len(entries) == 0 {
		return nil
	}
	for i := range entries {
		e := &entries[i]
		existing, err := store.Get(ctx, e.Source, e.Name)
		switch {
		case err == nil:
			if e.AutoLoad != nil {
				existing.AutoLoad = *e.AutoLoad
			}
			if e.RetentionCount > 0 {
				existing.RetentionCount = e.RetentionCount
			}
			if err := store.Upsert(ctx, existing); err != nil {
				return fmt.Errorf("update %s/%s: %w", e.Source, e.Name, err)
			}

			continue
		case errors.Is(err, inventory.ErrStoreNotFound):
			// fall through to insert path below
		default:
			return fmt.Errorf("get %s/%s: %w", e.Source, e.Name, err)
		}
		// An entry without retention_count takes the store's default:
		// the server's auto_load_retention_default.
		if err := store.Upsert(ctx, inventory.Config{
			Source:         e.Source,
			Name:           e.Name,
			AutoLoad:       e.AutoLoad != nil && *e.AutoLoad,
			RetentionCount: e.RetentionCount,
		}); err != nil {
			return fmt.Errorf("insert %s/%s: %w", e.Source, e.Name, err)
		}
	}

	return nil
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
