// Package benchutil provides synthetic data generation for benchmarks and testing.
package benchutil

import (
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strconv"
	"strings"

	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// Tier mix probabilities. DefaultTierDist is the five-class mix used by
// DefaultConfig; s3RealisticTierDist exercises all 11 storage classes
// for S3RealisticConfig (legacy lifecycle tiers + the Intelligent-
// Tiering family). Each map's values sum to 1.0.
const (
	defaultProbStandard   = 0.60
	defaultProbStandardIA = 0.15
	defaultProbGlacierIR  = 0.10
	defaultProbITFrequent = 0.10
	defaultProbITArchive  = 0.05

	s3ProbStandard         = 0.25
	s3ProbStandardIA       = 0.15
	s3ProbGlacierIR        = 0.07
	s3ProbGlacierFR        = 0.05
	s3ProbDeepArchive      = 0.08
	s3ProbITFrequent       = 0.12
	s3ProbITInfrequent     = 0.10
	s3ProbITArchiveInstant = 0.06
	s3ProbITArchive        = 0.06
	s3ProbITDeepArchive    = 0.04
	s3ProbITFrequentSmall  = 0.02

	twoClassesProbStandard = 0.70
)

//nolint:gochecknoglobals // immutable benchmark tier distribution
var defaultTierDist = map[tiers.ID]float64{
	tiers.Standard:   defaultProbStandard,
	tiers.StandardIA: defaultProbStandardIA,
	tiers.GlacierIR:  defaultProbGlacierIR,
	tiers.ITFrequent: defaultProbITFrequent,
	tiers.ITArchive:  defaultProbITArchive,
}

//nolint:gochecknoglobals // immutable benchmark tier distribution
var s3RealisticTierDist = map[tiers.ID]float64{
	tiers.Standard:         s3ProbStandard,
	tiers.StandardIA:       s3ProbStandardIA,
	tiers.GlacierIR:        s3ProbGlacierIR,
	tiers.GlacierFR:        s3ProbGlacierFR,
	tiers.DeepArchive:      s3ProbDeepArchive,
	tiers.ITFrequent:       s3ProbITFrequent,
	tiers.ITInfrequent:     s3ProbITInfrequent,
	tiers.ITArchiveInstant: s3ProbITArchiveInstant,
	tiers.ITArchive:        s3ProbITArchive,
	tiers.ITDeepArchive:    s3ProbITDeepArchive,
	tiers.ITFrequentSmall:  s3ProbITFrequentSmall,
}

// Synthetic directory depth used by DefaultConfig.
const defaultMaxDepth = 6

// Fanout and depth used by S3RealisticConfig, modelling
// bucket/type/year/month/day/user/file paths.
const (
	s3PrefixFanout = 15
	s3MaxDepth     = 7
)

// FakeObject represents a synthetic S3 object for benchmarks.
type FakeObject struct {
	Key    string
	Size   uint64
	TierID tiers.ID
}

// GeneratorConfig configures synthetic data generation.
type GeneratorConfig struct {
	TierDistribution map[tiers.ID]float64
	// Shape selects the path-generation strategy: "" / "uniform",
	// "deep_pyramid", "unique_dirs" or "hash_dirs".
	Shape        string
	NumObjects   int
	PrefixFanout int
	MaxDepth     int
	Seed         int64
}

// DefaultConfig returns a reasonable default configuration.
func DefaultConfig(numObjects int) GeneratorConfig {
	return GeneratorConfig{
		NumObjects:       numObjects,
		PrefixFanout:     10,
		MaxDepth:         defaultMaxDepth,
		TierDistribution: cloneTierDist(defaultTierDist),
		Seed:             BenchmarkSeed,
	}
}

// S3RealisticConfig returns a config that generates S3-like paths and
// a tier distribution that exercises all 11 storage classes. Most
// real enterprise buckets have objects across nearly every class — a
// few in legacy Standard, some auto-classed by Intelligent-Tiering
// into all of its access sub-tiers, plus deliberate lifecycle rules
// pushing cold data to Glacier/Deep Archive. Aggregated prefixes
// (toward the root) end up with non-zero counts in every tier
// column, which matches the on-disk reality.
func S3RealisticConfig(numObjects int) GeneratorConfig {
	return GeneratorConfig{
		NumObjects:       numObjects,
		PrefixFanout:     s3PrefixFanout,
		MaxDepth:         s3MaxDepth,
		TierDistribution: cloneTierDist(s3RealisticTierDist),
		Seed:             BenchmarkSeed,
	}
}

// cloneTierDist returns a copy of a canonical distribution so callers
// can safely mutate per-config TierDistribution without leaking back to
// the package-level table.
func cloneTierDist(src map[tiers.ID]float64) map[tiers.ID]float64 {
	return maps.Clone(src)
}

const (
	ShapeUniform     = "uniform"
	ShapeDeepPyramid = "deep_pyramid"
	ShapeUniqueDirs  = "unique_dirs"
	ShapeHashDirs    = "hash_dirs"
)

const (
	deepYearCount   = 5
	deepMonthsCount = 12
	deepDaysCount   = 28
	deepHoursCount  = 24
	deepLeafFanout  = 256
	deepExtraLevels = 6
)

// S3DeepPyramidConfig models a narrow-top / wide-bottom S3 inventory:
// few shared org/dataset roots, dated partitions, then deep
// sub-category levels with large leaf fan-out.
func S3DeepPyramidConfig(numObjects int) GeneratorConfig {
	cfg := S3RealisticConfig(numObjects)
	cfg.Shape = ShapeDeepPyramid
	cfg.MaxDepth = 4 + deepExtraLevels
	cfg.PrefixFanout = deepLeafFanout

	return cfg
}

// uniqueDirsUsers is how many user directories ShapeUniqueDirs spreads
// its per-object directories across.
const uniqueDirsUsers = 1000

// S3UniqueDirsConfig models an inventory with a directory per object,
// as uploads/<user>/<uuid>/<file> stores lay out: about one prefix per
// object, the most prefixes per object a common layout has.
func S3UniqueDirsConfig(numObjects int) GeneratorConfig {
	cfg := S3RealisticConfig(numObjects)
	cfg.Shape = ShapeUniqueDirs

	return cfg
}

// S3HashDirsConfig models a content-addressed store, as container
// registries lay out: a directory named by its SHA-256 per object, the
// names that compress least.
func S3HashDirsConfig(numObjects int) GeneratorConfig {
	cfg := S3RealisticConfig(numObjects)
	cfg.Shape = ShapeHashDirs

	return cfg
}

// S3TwoClassesConfig is S3RealisticConfig with every object in STANDARD
// or STANDARD_IA.
func S3TwoClassesConfig(numObjects int) GeneratorConfig {
	cfg := S3RealisticConfig(numObjects)
	cfg.TierDistribution = map[tiers.ID]float64{
		tiers.Standard:   twoClassesProbStandard,
		tiers.StandardIA: 1 - twoClassesProbStandard,
	}

	return cfg
}

// manyClassesDepth keeps S3ManyClassesConfig's directories few enough to
// hold several objects each.
const manyClassesDepth = 2

// S3ManyClassesConfig models directories of several objects, each in any
// storage class: most prefixes hold several classes, up to all of them.
func S3ManyClassesConfig(numObjects int) GeneratorConfig {
	cfg := S3RealisticConfig(numObjects)
	cfg.MaxDepth = manyClassesDepth
	cfg.TierDistribution = make(map[tiers.ID]float64, tiers.NumTiers)
	for id := range tiers.NumTiers {
		if _, small := tiers.SmallParent(id); !small {
			cfg.TierDistribution[id] = 1
		}
	}
	for id := range cfg.TierDistribution {
		cfg.TierDistribution[id] = 1 / float64(len(cfg.TierDistribution))
	}

	return cfg
}

// Generator generates synthetic S3 inventory data.
type Generator struct {
	rng *rand.Rand
	// tierIDs are cfg.TierDistribution's keys in ID order: map iteration
	// order is random, which would make a seeded generator assign
	// different tiers on every run.
	tierIDs []tiers.ID
	cfg     GeneratorConfig
}

// NewGenerator creates a new data generator.
func NewGenerator(cfg GeneratorConfig) *Generator {
	seed := cfg.Seed
	if seed == 0 {
		seed = BenchmarkSeed
	}

	return &Generator{
		cfg:     cfg,
		rng:     rand.New(rand.NewSource(seed)),
		tierIDs: slices.Sorted(maps.Keys(cfg.TierDistribution)),
	}
}

// Generate returns a slice of synthetic objects.
func (g *Generator) Generate() []FakeObject {
	objects := make([]FakeObject, g.cfg.NumObjects)

	for i := range g.cfg.NumObjects {
		objects[i] = g.generateObject()
	}

	return objects
}

// Stream emits NumObjects synthetic objects through visit without
// materialising the full slice.
func (g *Generator) Stream(visit func(FakeObject)) {
	for range g.cfg.NumObjects {
		visit(g.generateObject())
	}
}

// Next returns one synthetic object.
func (g *Generator) Next() FakeObject {
	return g.generateObject()
}

func (g *Generator) generateObject() FakeObject {
	obj := FakeObject{
		Key:    g.generateKey(),
		Size:   g.generateSize(),
		TierID: g.generateTier(),
	}
	obj.TierID = tiers.Resolve(obj.TierID, obj.Size)

	return obj
}

func (g *Generator) generateKey() string {
	switch g.cfg.Shape {
	case ShapeDeepPyramid:
		return g.generateDeepPyramidKey()
	case ShapeUniqueDirs:
		return g.generateUniqueDirKey()
	case ShapeHashDirs:
		return g.generateHashDirKey()
	}
	// Determine depth (1 to MaxDepth)
	depth := 1 + g.rng.Intn(g.cfg.MaxDepth)

	// Build path
	path := ""
	var pathBuilder strings.Builder
	for range depth {
		segment := g.generateSegment()
		pathBuilder.WriteString(segment + "/")
	}
	path += pathBuilder.String()

	// Add filename
	path += g.generateFilename()

	return path
}

//nolint:gochecknoglobals // pure read-only seed data for synthetic paths
var (
	deepOrgPool = []string{
		"customer-data-warehouse",
		"application-event-logs",
		"machine-learning-features",
		"analytics-pipeline-outputs",
		"transactional-database-snapshots",
		"realtime-streaming-archive",
		"third-party-vendor-exports",
		"observability-trace-storage",
	}
	deepDatasetPool = []string{
		"page-view-events",
		"user-engagement-metrics",
		"transaction-records",
		"clickstream-aggregations",
		"session-replay-frames",
		"a-b-experiment-results",
		"recommendation-model-predictions",
		"fraud-detection-features",
		"customer-support-tickets",
		"inventory-stock-movements",
		"billing-invoice-line-items",
		"audit-log-events",
	}
	deepCategoryPool = []string{
		"feature-encoding-pipeline-v2",
		"raw-ingestion-batch-staging",
		"delta-table-snapshot-current",
		"parquet-rewrite-compacted",
		"intermediate-aggregation-state",
		"validated-deduplicated-output",
		"schema-evolution-migration-step",
		"backfill-recovery-window",
		"streaming-checkpoint-archive",
		"join-broadcast-intermediate",
		"sample-fraction-debug-dump",
		"reconciliation-side-output",
		"shuffle-partition-spilled",
		"materialized-view-refresh-state",
		"experimental-cohort-snapshot",
		"long-tail-bucket-overflow",
	}
)

// generateDeepPyramidKey produces:
//
//	<org>/<dataset>/year=YYYY/month=YYYY-MM/day=YYYY-MM-DD/
//	  hour=YYYY-MM-DD-HH/<category>/.../partition-<uuid>/<file>
func (g *Generator) generateDeepPyramidKey() string {
	const yearBase = 2020
	var b strings.Builder
	b.WriteString(deepOrgPool[g.rng.Intn(len(deepOrgPool))])
	b.WriteByte('/')
	b.WriteString(deepDatasetPool[g.rng.Intn(len(deepDatasetPool))])
	b.WriteByte('/')
	year := yearBase + g.rng.Intn(deepYearCount)
	month := 1 + g.rng.Intn(deepMonthsCount)
	day := 1 + g.rng.Intn(deepDaysCount)
	hour := g.rng.Intn(deepHoursCount)
	fmt.Fprintf(&b, "year=%04d/", year)
	fmt.Fprintf(&b, "month=%04d-%02d/", year, month)
	fmt.Fprintf(&b, "day=%04d-%02d-%02d/", year, month, day)
	fmt.Fprintf(&b, "hour=%04d-%02d-%02d-%02d/", year, month, day, hour)
	midLevels := 3 + g.rng.Intn(4)
	for range midLevels {
		b.WriteString(deepCategoryPool[g.rng.Intn(len(deepCategoryPool))])
		b.WriteByte('/')
	}
	fmt.Fprintf(&b, "partition-shard-%08x/", g.rng.Uint32()%uint32(deepLeafFanout))
	b.WriteString(g.generateFilename())

	return b.String()
}

// generateUniqueDirKey produces uploads/user_NNNNN/<uuid>/<file>.
func (g *Generator) generateUniqueDirKey() string {
	return fmt.Sprintf("uploads/user_%05d/%016x%016x/%s",
		g.rng.Intn(uniqueDirsUsers), g.rng.Uint64(), g.rng.Uint64(), g.generateFilename())
}

// generateHashDirKey produces blobs/sha256/<first 2 digits>/<sha256>/data.
func (g *Generator) generateHashDirKey() string {
	hash := fmt.Sprintf("%016x%016x%016x%016x", g.rng.Uint64(), g.rng.Uint64(), g.rng.Uint64(), g.rng.Uint64())

	return "blobs/sha256/" + hash[:2] + "/" + hash + "/data"
}

func (g *Generator) generateSegment() string {
	const (
		yearBase    = 2020
		yearSpan    = 5
		monthsCount = 12
		daysCount   = 28
	)
	// Mix of different segment types to create realistic structure
	segmentType := g.rng.Intn(4)

	switch segmentType {
	case 0: // Date-like: 2024, 01, 15
		formats := []string{
			strconv.Itoa(yearBase + g.rng.Intn(yearSpan)),  // year
			fmt.Sprintf("%02d", 1+g.rng.Intn(monthsCount)), // month
			fmt.Sprintf("%02d", 1+g.rng.Intn(daysCount)),   // day
			fmt.Sprintf("hour=%02d", g.rng.Intn(24)),       // hour partition
			fmt.Sprintf("dt=%d-%02d-%02d", yearBase+g.rng.Intn(yearSpan), 1+g.rng.Intn(monthsCount), 1+g.rng.Intn(daysCount)),
		}

		return formats[g.rng.Intn(len(formats))]

	case 1: // ID-like: user_12345, account_abc
		prefixes := []string{"user", "account", "tenant", "org", "project"}
		prefix := prefixes[g.rng.Intn(len(prefixes))]
		id := g.rng.Intn(g.cfg.PrefixFanout * 100)

		return fmt.Sprintf("%s_%05d", prefix, id)

	case 2: // Category: logs, data, exports, backups
		categories := []string{"logs", "data", "exports", "backups", "raw", "processed", "archive", "tmp"}

		return categories[g.rng.Intn(len(categories))]

	default: // Simple alphabetic: a, b, ..., z, aa, ab, ...
		return g.generateAlphaSegment()
	}
}

func (g *Generator) generateAlphaSegment() string {
	const lettersInAlphabet = 26
	// Generate segments like: a, b, ..., z, aa, ab, ..., zz
	n := g.rng.Intn(g.cfg.PrefixFanout)
	if n < lettersInAlphabet {
		return string(rune('a' + n))
	}

	return string(rune('a'+n/lettersInAlphabet-1)) + string(rune('a'+n%lettersInAlphabet))
}

func (g *Generator) generateFilename() string {
	extensions := []string{".json", ".csv", ".parquet", ".txt", ".gz", ".log", ".dat"}
	ext := extensions[g.rng.Intn(len(extensions))]

	return fmt.Sprintf("file_%08x%s", g.rng.Uint32(), ext)
}

func (g *Generator) generateSize() uint64 {
	return samplePowerLawSize(g.rng)
}

func (g *Generator) generateTier() tiers.ID {
	if len(g.cfg.TierDistribution) == 0 {
		return tiers.Standard
	}

	r := g.rng.Float64()
	cumulative := 0.0

	for _, tierID := range g.tierIDs {
		cumulative += g.cfg.TierDistribution[tierID]
		if r < cumulative {
			return tierID
		}
	}

	return tiers.Standard
}

// GenerateKeys returns just the keys for trie-building benchmarks.
func GenerateKeys(numObjects int, shape string) []string {
	switch shape {
	case ShapeDeepNarrow:
		return generateDeepNarrowKeys(numObjects)
	case ShapeWideShallow:
		return generateWideShallowKeys(numObjects)
	case ShapeBalanced:
		return generateBalancedKeys(numObjects)
	case ShapeS3Realistic:
		return generateS3RealisticKeys(numObjects)
	case ShapeWideSingleLevel:
		return generateWideSingleLevelKeys(numObjects)
	default:
		return generateS3RealisticKeys(numObjects)
	}
}

// Tree shape generators (moved from triebuild benchmarks for reuse)

func generateDeepNarrowKeys(size int) []string {
	keys := make([]string, size)
	depth := 20
	numBranches := 26
	filesPerLeaf := max(size/numBranches, 1)

	idx := 0
	for branch := 0; idx < size && branch < numBranches; branch++ {
		prefix := ""
		var prefixBuilder strings.Builder
		for range depth {
			fmt.Fprintf(&prefixBuilder, "%c/", 'a'+byte(branch))
		}
		prefix += prefixBuilder.String()
		for f := 0; idx < size && f < filesPerLeaf; f++ {
			keys[idx] = fmt.Sprintf("%sfile%d.txt", prefix, f)
			idx++
		}
	}

	return keys[:idx]
}

func generateWideShallowKeys(size int) []string {
	keys := make([]string, size)
	filesPerPrefix := 5
	numPrefixes := max(size/filesPerPrefix, 1)

	idx := 0
	for p := 0; idx < size && p < numPrefixes; p++ {
		prefix := fmt.Sprintf("prefix%05d/", p)
		for f := 0; idx < size && f < filesPerPrefix; f++ {
			keys[idx] = fmt.Sprintf("%sfile%d.txt", prefix, f)
			idx++
		}
	}

	return keys[:idx]
}

func generateBalancedKeys(size int) []string {
	keys := make([]string, size)
	branchFactor := 26
	depth := 3

	idx := 0
	var generate func(prefix string, level int)
	generate = func(prefix string, level int) {
		if idx >= size {
			return
		}
		if level >= depth {
			for f := 0; f < 5 && idx < size; f++ {
				keys[idx] = fmt.Sprintf("%sfile%d.txt", prefix, f)
				idx++
			}

			return
		}
		for c := 0; c < branchFactor && idx < size; c++ {
			generate(fmt.Sprintf("%s%c/", prefix, 'a'+byte(c)), level+1)
		}
	}
	generate("", 0)

	return keys[:idx]
}

func generateS3RealisticKeys(size int) []string {
	const daysInMonth = 28
	rng := rand.New(rand.NewSource(BenchmarkSeed))
	keys := make([]string, size)

	prefixes := []string{"data", "logs", "backups", "exports", "uploads"}
	years := []string{"2022", "2023", "2024"}
	months := []string{"01", "02", "03", "04", "05", "06", "07", "08", "09", "10", "11", "12"}
	extensions := []string{".json", ".csv", ".parquet", ".txt", ".gz"}

	for i := range size {
		prefix := prefixes[rng.Intn(len(prefixes))]
		year := years[rng.Intn(len(years))]
		month := months[rng.Intn(len(months))]
		day := fmt.Sprintf("%02d", rng.Intn(daysInMonth)+1)
		userID := fmt.Sprintf("user%05d", rng.Intn(1000))
		fileID := fmt.Sprintf("file_%08x", rng.Uint32())
		ext := extensions[rng.Intn(len(extensions))]

		keys[i] = fmt.Sprintf("%s/%s/%s/%s/%s/%s%s", prefix, year, month, day, userID, fileID, ext)
	}

	return keys
}

func generateWideSingleLevelKeys(size int) []string {
	keys := make([]string, size)
	for i := range size {
		keys[i] = fmt.Sprintf("root/child%07d/file.txt", i)
	}

	return keys
}
