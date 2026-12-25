// Command s3-inv-db-server starts an HTTP server for querying S3 inventory indexes.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
	"net/netip"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/eunmann/s3-inv-db/internal/appconfig"
	"github.com/eunmann/s3-inv-db/internal/autoload"
	"github.com/eunmann/s3-inv-db/internal/buildinfo"
	"github.com/eunmann/s3-inv-db/internal/server"
	"github.com/eunmann/s3-inv-db/pkg/logging"
	"github.com/eunmann/s3-inv-db/pkg/sysmem"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

// errNegativeSize is returned when a human size string parses to a negative value.
var errNegativeSize = errors.New("negative size")

// Server-flag defaults split out as constants so the call-site reads
// declaratively and `mnd` lint stops flagging the literals.
const (
	defaultAutoLoadRetention = 2
	// HeadroomDivisor: 1/headroomDivisor of MaxIndexDisk is reserved as
	// unused buffer so loads that exceed their size estimate have room.
	headroomDivisor = 5
	// Power-of-two byte multipliers for "KiB/MiB/GiB/TiB" suffixes.
	bitsPerTebibyte = 40
	bitsPerGibibyte = 30
	bitsPerMebibyte = 20
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

// serverFlags collects the raw flag *values for run(). Filled by
// defineFlags before flag.Parse; resolveRuntimeOptions merges them with
// file config into the final server.RuntimeOptions.
type serverFlags struct {
	version           *bool
	configPath        *string
	addr              *string
	verbose           *bool
	prettyLogs        *bool
	priceTablePath    *string
	s3Source          *string
	indexSource       *string
	cacheDir          *string
	autoLoad          *bool
	pollInterval      *time.Duration
	discoveryRefresh  *time.Duration
	maxIndexDisk      *string
	maxConcurrentJobs *int
	autoLoadRetention *uint
	queryBatchMax     *int
	levelCache        *string
	trustedProxies    *string
	allowedHosts      *string
	basePath          *string
}

func defineFlags(fs *flag.FlagSet) *serverFlags {
	return &serverFlags{
		version:           fs.Bool("version", false, "print the version and exit"),
		configPath:        fs.String("config", "", "path to JSON config file (overridden by explicit flags)"),
		addr:              fs.String("addr", ":8080", "HTTP server address"),
		verbose:           fs.Bool("verbose", false, "enable debug logging"),
		prettyLogs:        fs.Bool("pretty-logs", false, "use human-friendly console output"),
		priceTablePath:    fs.String("price-table", "", "path to custom price table JSON (default: US East 1 prices)"),
		s3Source:          fs.String("s3-source", "", "S3 URI to discover inventories under (e.g., s3://bucket/inventory-data/)"),
		indexSource:       fs.String("index-source", "", "S3 URI builds publish indexes under (s3-inv-db build --out s3://...); loads download a published run's index instead of building it"),
		cacheDir:          fs.String("cache-dir", "/var/cache/s3inv", "local directory for built indexes downloaded from S3"),
		autoLoad:          fs.Bool("auto-load", false, "load new inventory runs by themselves; needs --max-index-disk (default: on when --max-index-disk is set)"),
		pollInterval:      fs.Duration("auto-load-poll-interval", autoload.DefaultPollInterval, "discovery polling interval"),
		discoveryRefresh:  fs.Duration("discovery-refresh-interval", server.DefaultDiscoveryRefreshInterval, "interval at which the background discovery refresher updates the cached snapshot served by HTTP handlers"),
		maxIndexDisk:      fs.String("max-index-disk", "", "max cumulative on-disk bytes for loaded indexes (e.g. 100GB); turns --auto-load on unless it is set to false"),
		maxConcurrentJobs: fs.Int("max-concurrent-jobs", 1, "max jobs (auto-loads and manual builds) running at once"),
		autoLoadRetention: fs.Uint("auto-load-retention-default", defaultAutoLoadRetention, "how many of an inventory's newest runs auto-load keeps loaded when the config file doesn't say"),
		queryBatchMax:     fs.Int("query-batch-max", 0, "max prefixes per batch stats request (0 = handler default)"),
		levelCache:        fs.String("level-cache", "64MiB", "memory for the order of large browse/compare levels, so paging through one is O(page) (0 = off)"),
		allowedHosts:      fs.String("allowed-hosts", "", "comma-separated host names or IPs requests may be addressed to; others get 421 (default: any)"),
		trustedProxies:    fs.String("trusted-proxies", "", "comma-separated CIDRs/IPs of reverse proxies whose X-Forwarded-For is trusted (default: none; the TCP peer is the client)"),
		basePath:          fs.String("base-path", "", "URL prefix to serve every route under behind a reverse proxy, e.g. /admin/inventory (default: the root); /healthz also answers at the root"),
	}
}

func resolveRuntimeOptions(f *serverFlags, fileCfg *appconfig.Config, explicit map[string]bool, logger zerolog.Logger) (server.RuntimeOptions, error) {
	capStr := appconfig.PickFile(*f.maxIndexDisk, explicit["max-index-disk"], fileCfg, func(c *appconfig.Config) *string { return c.MaxIndexDisk })
	capBytes, err := parseSize(capStr)
	if err != nil {
		return server.RuntimeOptions{}, fmt.Errorf("max_index_disk: %w", err)
	}
	finalInterval, err := resolveDuration(*f.pollInterval, explicit["auto-load-poll-interval"], fileCfg, func(c *appconfig.Config) *string { return c.PollInterval })
	if err != nil {
		return server.RuntimeOptions{}, fmt.Errorf("auto_load_poll_interval: %w", err)
	}
	finalDiscoveryRefresh, err := resolveDuration(*f.discoveryRefresh, explicit["discovery-refresh-interval"], fileCfg, func(c *appconfig.Config) *string { return c.DiscoveryRefreshInterval })
	if err != nil {
		return server.RuntimeOptions{}, fmt.Errorf("discovery_refresh_interval: %w", err)
	}
	levelCacheStr := appconfig.PickFile(*f.levelCache, explicit["level-cache"], fileCfg, func(c *appconfig.Config) *string { return c.LevelCache })
	levelCacheBytes, err := parseSize(levelCacheStr)
	if err != nil {
		return server.RuntimeOptions{}, fmt.Errorf("level_cache: %w", err)
	}
	trustedProxies, err := resolveTrustedProxies(*f.trustedProxies, explicit["trusted-proxies"], fileCfg)
	if err != nil {
		return server.RuntimeOptions{}, fmt.Errorf("trusted_proxies: %w", err)
	}
	allowedHosts, err := resolveAllowedHosts(*f.allowedHosts, explicit["allowed-hosts"], fileCfg)
	if err != nil {
		return server.RuntimeOptions{}, fmt.Errorf("allowed_hosts: %w", err)
	}

	return server.RuntimeOptions{
		Addr:                     appconfig.PickFile(*f.addr, explicit["addr"], fileCfg, func(c *appconfig.Config) *string { return c.Addr }),
		S3Source:                 appconfig.PickFile(*f.s3Source, explicit["s3-source"], fileCfg, func(c *appconfig.Config) *string { return c.S3Source }),
		IndexSource:              appconfig.PickFile(*f.indexSource, explicit["index-source"], fileCfg, func(c *appconfig.Config) *string { return c.IndexSource }),
		CacheDir:                 appconfig.PickFile(*f.cacheDir, explicit["cache-dir"], fileCfg, func(c *appconfig.Config) *string { return c.CacheDir }),
		PriceTablePath:           appconfig.PickFile(*f.priceTablePath, explicit["price-table"], fileCfg, func(c *appconfig.Config) *string { return c.PriceTable }),
		AutoLoad:                 resolveAutoLoad(*f.autoLoad, explicit["auto-load"], fileCfg),
		PollInterval:             finalInterval,
		DiscoveryRefreshInterval: finalDiscoveryRefresh,
		MaxIndexDisk:             capBytes,
		IndexHeadroomBytes:       capBytes / headroomDivisor,
		MaxConcurrentJobs:        appconfig.PickFile(*f.maxConcurrentJobs, explicit["max-concurrent-jobs"], fileCfg, func(c *appconfig.Config) *int { return c.MaxConcurrentJobs }),
		AutoLoadRetentionDefault: appconfig.PickFile(uint32(*f.autoLoadRetention), explicit["auto-load-retention-default"], fileCfg, func(c *appconfig.Config) *uint32 { return c.AutoLoadRetentionDefault }),
		QueryBatchMax:            appconfig.PickFile(*f.queryBatchMax, explicit["query-batch-max"], fileCfg, func(c *appconfig.Config) *int { return c.QueryBatchMax }),
		LevelCacheBytes:          int64(min(levelCacheBytes, math.MaxInt64)),
		TrustedProxies:           trustedProxies,
		AllowedHosts:             allowedHosts,
		BasePath:                 appconfig.PickFile(*f.basePath, explicit["base-path"], fileCfg, func(c *appconfig.Config) *string { return c.BasePath }),
		InventoryConfigs:         inventoryConfigsFromFile(fileCfg),
		Logger:                   logger,
	}, nil
}

func run() error {
	fs := flag.NewFlagSet("s3-inv-db-server", flag.ExitOnError)
	f := defineFlags(fs)
	if err := fs.Parse(os.Args[1:]); err != nil {
		return fmt.Errorf("parse flags: %w", err)
	}
	if *f.version {
		fmt.Println(buildinfo.Get().Line("s3-inv-db-server"))

		return nil
	}

	fileCfg, err := appconfig.Load(*f.configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	explicit := map[string]bool{}
	fs.Visit(func(fl *flag.Flag) { explicit[fl.Name] = true })

	finalVerbose := appconfig.PickFile(*f.verbose, explicit["verbose"], fileCfg, func(c *appconfig.Config) *bool { return c.Verbose })
	finalPretty := appconfig.PickFile(*f.prettyLogs, explicit["pretty-logs"], fileCfg, func(c *appconfig.Config) *bool { return c.PrettyLogs })

	logger := logging.NewLogger(logging.Options{Debug: finalVerbose, Human: finalPretty})
	log.Logger = logger

	memLimit := sysmem.ApplyMemoryLimit(sysmem.DefaultMemoryLimitFraction)
	logger.Info().
		Int64("bytes", memLimit.Bytes).
		Str("source", string(memLimit.Source)).
		Int64("env_bytes", memLimit.EnvBytes).
		Int64("cgroup_bytes", memLimit.CgroupBytes).
		Int64("sysmem_fraction_bytes", memLimit.SysmemFractionBytes).
		Msg("process memory limit configured")

	opts, err := resolveRuntimeOptions(f, fileCfg, explicit, logger)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := server.BootstrapAndRun(ctx, opts); err != nil {
		return fmt.Errorf("server: %w", err)
	}

	return nil
}

func resolveDuration(flagVal time.Duration, explicit bool, cfg *appconfig.Config, get func(*appconfig.Config) *string) (time.Duration, error) {
	if explicit {
		return flagVal, nil
	}
	if cfg != nil {
		if p := get(cfg); p != nil {
			d, err := time.ParseDuration(*p)
			if err != nil {
				return 0, fmt.Errorf("parse duration %q: %w", *p, err)
			}

			return d, nil
		}
	}

	return flagVal, nil
}

// resolveAutoLoad applies flag > file precedence; nil when neither says.
func resolveAutoLoad(flagVal, explicit bool, cfg *appconfig.Config) *bool {
	if explicit {
		return &flagVal
	}
	if cfg == nil {
		return nil
	}

	return cfg.AutoLoad
}

// resolveTrustedProxies applies flag > file > none precedence to the
// trusted reverse-proxy list.
func resolveTrustedProxies(flagVal string, explicit bool, cfg *appconfig.Config) ([]netip.Prefix, error) {
	entries := strings.Split(flagVal, ",")
	if !explicit && cfg != nil {
		entries = cfg.TrustedProxies
	}
	prefixes, err := appconfig.ParsePrefixes(entries)
	if err != nil {
		return nil, fmt.Errorf("parse: %w", err)
	}

	return prefixes, nil
}

// resolveAllowedHosts applies flag > file > none precedence to the
// allowed host names.
func resolveAllowedHosts(flagVal string, explicit bool, cfg *appconfig.Config) ([]string, error) {
	entries := strings.Split(flagVal, ",")
	if !explicit && cfg != nil {
		entries = cfg.AllowedHosts
	}
	hosts, err := appconfig.ParseHosts(entries)
	if err != nil {
		return nil, fmt.Errorf("parse: %w", err)
	}

	return hosts, nil
}

func inventoryConfigsFromFile(cfg *appconfig.Config) []server.InventoryConfigEntry {
	if cfg == nil || len(cfg.Inventories) == 0 {
		return nil
	}
	out := make([]server.InventoryConfigEntry, 0, len(cfg.Inventories))
	for i := range cfg.Inventories {
		e := &cfg.Inventories[i]
		out = append(out, server.InventoryConfigEntry{
			Source:         e.Source,
			Name:           e.Name,
			AutoLoad:       e.AutoLoad,
			RetentionCount: e.RetentionCount,
		})
	}

	return out
}

// sizeSuffixes maps human-size suffixes to their byte multipliers.
// Ordered longest-first so HasSuffix matches "TiB" before "B".
//
//nolint:gochecknoglobals // immutable suffix table
var sizeSuffixes = []struct {
	suffix string
	mult   uint64
}{
	{"TIB", 1 << bitsPerTebibyte},
	{"GIB", 1 << bitsPerGibibyte},
	{"MIB", 1 << bitsPerMebibyte},
	{"KIB", 1 << 10},
	{"TB", 1e12},
	{"GB", 1e9},
	{"MB", 1e6},
	{"KB", 1e3},
}

// parseSize accepts "", a raw byte count, or a number with a suffix
// (KB/MB/GB/TB and KiB/MiB/GiB/TiB) and returns bytes.
func parseSize(s string) (uint64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	var mult uint64 = 1
	upper := strings.ToUpper(s)
	for _, sx := range sizeSuffixes {
		if strings.HasSuffix(upper, sx.suffix) {
			mult, s = sx.mult, s[:len(s)-len(sx.suffix)]

			break
		}
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0, fmt.Errorf("parse %q: %w", s, err)
	}
	if n < 0 {
		return 0, fmt.Errorf("%w %q", errNegativeSize, s)
	}

	return uint64(n * float64(mult)), nil
}
