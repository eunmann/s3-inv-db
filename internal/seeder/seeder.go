// Package seeder generates synthetic S3 inventory index directories for local development.
package seeder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/eunmann/s3-inv-db/internal/benchutil"
	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/rs/zerolog"
)

// Sentinel errors for Run config validation.
var (
	errCountNotPositive   = errors.New("count must be > 0")
	errObjectsNotPositive = errors.New("objects must be > 0")
	errUnknownTarget      = errors.New("unknown seeder target")
)

// File-mode constants for seeded output. Owner-only access is the
// right default for synthetic data written into a developer-controlled
// working directory.
const (
	outputDirMode   = format.DirPerm
	summaryFileMode = format.FilePerm
)

// Target selects the seeder output sink.
type Target string

const (
	// TargetLocal writes built indexes to a local directory.
	TargetLocal Target = "local"
	// TargetS3 uploads simulated S3 Inventory layouts (manifest + CSV.gz or Parquet) to S3 or a local S3-compatible server.
	TargetS3 Target = "s3"
)

// Config configures the seeder.
type Config struct {
	Logger           zerolog.Logger
	S3               S3Config
	Target           Target
	OutputDir        string
	Preset           string
	Count            int
	RunsPerInventory int
	RunStep          time.Duration
	Objects          int
	// ObjectsPerConfig, when non-empty, overrides Objects for the i-th
	// inventory; cycles modulo len.
	ObjectsPerConfig []int
	Seed             int64
	// SortedKeys has UploadMultiChunkInventory write the objects in key
	// order across its chunks. S3 Inventory guarantees no order, so
	// this is the best case for in-order paths; the default random order
	// is the realistic one.
	SortedKeys bool
	// OldVersions has UploadMultiChunkInventory list every version: each
	// object of the preset once more as an older version. Objects counts
	// both.
	OldVersions bool
	// OldVersionsInGlacier puts OldVersions' older versions in GLACIER,
	// as a lifecycle rule does, instead of their object's class.
	OldVersionsInGlacier bool
	// Format is the S3 target's data file format; empty is FormatCSV.
	Format Format
}

func (c Config) objectsForConfig(i int) int {
	if len(c.ObjectsPerConfig) == 0 {
		return c.Objects
	}

	return c.ObjectsPerConfig[i%len(c.ObjectsPerConfig)]
}

// InventoryInfo describes a generated inventory.
type InventoryInfo struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Path     string `json:"path"`
	Objects  int    `json:"objects"`
	Prefixes int    `json:"prefixes"`
}

// Summary contains metadata about all generated inventories.
type Summary struct {
	GeneratedAt time.Time       `json:"generated_at"`
	Duration    string          `json:"duration"`
	Inventories []InventoryInfo `json:"inventories"`
}

// Run executes the seeder, generating all inventories. Target selects
// between writing pre-built indexes locally and uploading synthetic AWS S3
// Inventory layouts (manifest + CSV.gz or Parquet) to S3 or a local
// S3-compatible server.
func Run(ctx context.Context, cfg Config) error {
	startTime := time.Now()

	if cfg.Target == "" {
		cfg.Target = TargetLocal
	}
	if cfg.Format == "" {
		cfg.Format = FormatCSV
	}

	// Go 1.22+ `for range int` panics on negative values, and a zero
	// count/objects is a silent no-op that's almost never what the user
	// wants — reject both explicitly.
	if cfg.Count <= 0 {
		return fmt.Errorf("%w, got %d", errCountNotPositive, cfg.Count)
	}
	if cfg.Objects <= 0 {
		return fmt.Errorf("%w, got %d", errObjectsNotPositive, cfg.Objects)
	}

	logEv := cfg.Logger.Info().
		Str("target", string(cfg.Target)).
		Int("count", cfg.Count).
		Int("objects", cfg.Objects).
		Str("preset", cfg.Preset)
	switch cfg.Target {
	case TargetLocal:
		logEv = logEv.Str("output_dir", cfg.OutputDir)
	case TargetS3:
		if _, err := encodingFor(cfg.Format); err != nil {
			return err
		}
		logEv = logEv.Str("s3_bucket", cfg.S3.Bucket).Str("s3_prefix", cfg.S3.Prefix).Str("s3_src_bucket", cfg.S3.SrcBucket).Str("format", string(cfg.Format))
	default:
		return fmt.Errorf("%w: %q", errUnknownTarget, cfg.Target)
	}
	logEv.Msg("starting seeder")

	switch cfg.Target {
	case TargetLocal:
		return runLocal(ctx, cfg, startTime)
	case TargetS3:
		return runS3(ctx, cfg, startTime)
	default:
		return fmt.Errorf("%w: %q", errUnknownTarget, cfg.Target)
	}
}

func runLocal(ctx context.Context, cfg Config, startTime time.Time) error {
	if err := os.MkdirAll(cfg.OutputDir, outputDirMode); err != nil {
		return fmt.Errorf("create output directory: %w", err)
	}

	inventories := make([]InventoryInfo, 0, cfg.Count)
	for i := range cfg.Count {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("context: %w", err)
		}
		// Always offset per inventory so distinct inventories get distinct
		// data, including when the user didn't pass --seed (cfg.Seed == 0).
		// Adding 1 keeps invSeed non-zero so the generator never falls back
		// to its built-in default seed.
		invSeed := cfg.Seed + int64(i+1)*1000

		info, err := generateInventory(ctx, cfg, i+1, invSeed)
		if err != nil {
			return fmt.Errorf("generate inventory %d: %w", i+1, err)
		}
		inventories = append(inventories, info)

		cfg.Logger.Info().
			Str("id", info.ID).
			Int("objects", info.Objects).
			Int("prefixes", info.Prefixes).
			Msg("generated inventory")
	}

	if err := writeSummary(cfg.OutputDir, inventories, startTime); err != nil {
		return fmt.Errorf("write summary: %w", err)
	}

	cfg.Logger.Info().
		Int("total_inventories", len(inventories)).
		Str("duration", time.Since(startTime).Round(time.Millisecond).String()).
		Msg("seeding complete")

	return nil
}

func runS3(ctx context.Context, cfg Config, startTime time.Time) error {
	if err := cfg.S3.Validate(); err != nil {
		return fmt.Errorf("invalid s3 config: %w", err)
	}
	if cfg.RunsPerInventory <= 0 {
		cfg.RunsPerInventory = 1
	}
	if cfg.RunStep <= 0 {
		cfg.RunStep = 24 * time.Hour
	}

	client, err := newS3Client(ctx)
	if err != nil {
		return fmt.Errorf("s3 client: %w", err)
	}

	// Anchor all runs to a single "now" so timestamps stagger
	// deterministically backwards (newest = now, then now-step, etc.).
	now := time.Now().UTC().Truncate(time.Second)

	totalRuns := 0
	for i := range cfg.Count {
		invSeed := cfg.Seed + int64(i+1)*1000
		invCfg := cfg
		invCfg.Objects = cfg.objectsForConfig(i)
		for r := range cfg.RunsPerInventory {
			runStamp := now.Add(-time.Duration(r) * cfg.RunStep)
			// Deterministic per-(inv, run) seed so re-seeding produces
			// the same data layout; otherwise re-runs would shuffle.
			runSeed := invSeed + int64(r+1)
			info, err := UploadMultiChunkInventory(ctx, client, invCfg, invCfg.S3, i+1, runSeed, runStamp, autoChunkCount(invCfg.Objects))
			if err != nil {
				return fmt.Errorf("upload inventory %d run %d: %w", i+1, r, err)
			}
			totalRuns++
			cfg.Logger.Info().
				Str("id", info.ID).
				Str("manifest", info.Path).
				Str("run", runStamp.Format("2006-01-02T15-04Z")).
				Int("objects", info.Objects).
				Msg("uploaded inventory run")
		}
	}

	cfg.Logger.Info().
		Int("inventory_configs", cfg.Count).
		Int("runs_per_inventory", cfg.RunsPerInventory).
		Int("total_runs", totalRuns).
		Str("duration", time.Since(startTime).Round(time.Millisecond).String()).
		Msg("seeding complete")

	return nil
}

// generateInventory generates a single inventory index directory.
func generateInventory(ctx context.Context, cfg Config, index int, seed int64) (InventoryInfo, error) {
	if err := ctx.Err(); err != nil {
		return InventoryInfo{}, fmt.Errorf("context: %w", err)
	}
	id := fmt.Sprintf("inv-%03d", index)
	name := fmt.Sprintf("Seed Inventory %d", index)
	outDir := filepath.Join(cfg.OutputDir, id)

	// extsort.IndexBuilder is a pure local-disk pipeline with no
	// cancellation surface; ctx ends here for the local target.
	prefixes, err := buildInventoryIndex(cfg, outDir, seed) //nolint:contextcheck // extsort.IndexBuilder has no ctx-aware API; local-disk pipeline.
	if err != nil {
		return InventoryInfo{}, err
	}

	absPath, err := filepath.Abs(outDir)
	if err != nil {
		absPath = outDir
	}

	return InventoryInfo{
		ID:       id,
		Name:     name,
		Path:     absPath,
		Objects:  cfg.Objects,
		Prefixes: prefixes,
	}, nil
}

// buildInventoryIndex builds the on-disk index for a single inventory.
// It deliberately takes no context: the underlying extsort builder runs
// purely against the local filesystem and exposes no cancellation hooks.
func buildInventoryIndex(cfg Config, outDir string, seed int64) (int, error) {
	genCfg := getGeneratorConfig(cfg.Preset, cfg.Objects)
	if seed != 0 {
		genCfg.Seed = seed
	}

	gen := benchutil.NewGenerator(genCfg)
	objects := gen.Generate()

	agg := extsort.NewAggregator(len(objects), 0)
	for _, obj := range objects {
		agg.AddObject(obj.Key, obj.Size, obj.TierID)
	}
	rows := agg.Drain()

	builder, err := extsort.NewIndexBuilder(outDir, "")
	if err != nil {
		return 0, fmt.Errorf("create index builder: %w", err)
	}
	if err := builder.SetPresentTiers(agg.PresentTiers()); err != nil {
		return 0, fmt.Errorf("set present tiers: %w", err)
	}

	for _, row := range rows {
		if err := builder.Add(row); err != nil {
			return 0, fmt.Errorf("add row: %w", err)
		}
	}

	if err := builder.Finalize(); err != nil {
		return 0, fmt.Errorf("finalize index: %w", err)
	}

	return int(builder.Count()), nil
}

// getGeneratorConfig returns a generator configuration for the given preset.
func getGeneratorConfig(preset string, numObjects int) benchutil.GeneratorConfig {
	switch preset {
	case "small":
		cfg := benchutil.DefaultConfig(numObjects)
		cfg.PrefixFanout = 5
		cfg.MaxDepth = 3

		return cfg
	case "medium":
		cfg := benchutil.DefaultConfig(numObjects)
		cfg.PrefixFanout = 10
		cfg.MaxDepth = 5

		return cfg
	case "large":
		cfg := benchutil.DefaultConfig(numObjects)
		cfg.PrefixFanout = 20
		cfg.MaxDepth = 8

		return cfg
	case "realistic":
		return benchutil.S3RealisticConfig(numObjects)
	case "two_classes", "two-classes":
		return benchutil.S3TwoClassesConfig(numObjects)
	case "many_classes", "many-classes":
		return benchutil.S3ManyClassesConfig(numObjects)
	case "deep_pyramid", "deep-pyramid":
		return benchutil.S3DeepPyramidConfig(numObjects)
	case "unique_dirs", "unique-dirs":
		return benchutil.S3UniqueDirsConfig(numObjects)
	case "hash_dirs", "hash-dirs":
		return benchutil.S3HashDirsConfig(numObjects)
	default:
		return benchutil.S3RealisticConfig(numObjects)
	}
}

// writeSummary writes a summary.json file with information about generated inventories.
func writeSummary(dir string, inventories []InventoryInfo, startTime time.Time) error {
	summary := Summary{
		GeneratedAt: startTime,
		Duration:    time.Since(startTime).Round(time.Millisecond).String(),
		Inventories: inventories,
	}

	data, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal summary: %w", err)
	}

	summaryPath := filepath.Join(dir, "summary.json")
	if err := os.WriteFile(summaryPath, data, summaryFileMode); err != nil {
		return fmt.Errorf("write summary file: %w", err)
	}

	return nil
}
