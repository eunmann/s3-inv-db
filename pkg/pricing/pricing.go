// Package pricing provides cost estimation for S3 storage tiers.
package pricing

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"os"

	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

const (
	bytesPerGB = 1024 * 1024 * 1024
	bytesPerKB = 1024

	// Minimum billable object size for Standard-IA, One Zone-IA, and
	// Glacier Instant Retrieval.
	minObjectSizeBytes = 128 * bytesPerKB

	// Per-object Glacier-rate metadata overhead (32 KiB).
	glacierMetadataOverheadBytes = 32 * bytesPerKB

	// Per-object Standard-rate index overhead (8 KiB) added to
	// Glacier-class objects.
	glacierIndexOverheadBytes = 8 * bytesPerKB
)

// US-East-1 (2025) per-GB-month pricing for every supported storage
// class. Centralising the literals here lets DefaultUSEast1Prices
// stay declaration-only and lets mnd ignore the table.
const (
	priceStandard          = 0.023
	priceStandardIA        = 0.0125
	priceOneZoneIA         = 0.01
	priceReducedRedundancy = 0.024 // Deprecated S3 class.
	priceGlacierIR         = 0.004
	priceGlacier           = 0.0036
	priceDeepArchive       = 0.00099
	priceExpressOneZone    = 0.11

	// Intelligent-Tiering access tiers (same rate as their standard
	// class equivalents). Listed separately so the JSON keys stay
	// self-documenting.
	priceITFrequent       = priceStandard
	priceITInfrequent     = priceStandardIA
	priceITArchiveInstant = priceGlacierIR
	priceITArchive        = priceGlacier
	priceITDeepArchive    = priceDeepArchive

	// IT objects below 128 KiB are charged at the Frequent rate with
	// no monitoring fee.
	priceITFrequentSmall = priceITFrequent

	// IT monitoring fee per 1,000 objects per month for objects >=
	// 128 KiB.
	monitoringPer1000Objects = 0.0025

	// Per-PUT/COPY/POST charge per 1,000 requests. Used by the
	// Compare view to estimate one-time upload cost.
	putPer1000Requests = 0.005
)

// microdollarsPerDollar is the cost unit the package quotes results
// in: 1 USD = 1,000,000 microdollars. Lets us keep integer math
// throughout without losing sub-cent precision on per-tier totals.
const microdollarsPerDollar = 1_000_000

// requestsPerThousand is the unit the AWS request-rate fields are
// quoted in (e.g. monitoring fee per 1,000 objects).
const requestsPerThousand = 1000.0

// PriceTable contains comprehensive S3 pricing information.
type PriceTable struct {
	// PerGBMonth maps tier names to USD per GB per month for storage.
	PerGBMonth map[string]float64 `json:"per_gb_month"`

	// MonitoringPer1000Objects is the Intelligent-Tiering monitoring fee
	// per 1,000 objects per month. Only applies to objects >= 128 KiB
	// (small objects land in INTELLIGENT_TIERING_FREQUENT_SMALL, which
	// is excluded from monitoring).
	MonitoringPer1000Objects float64 `json:"monitoring_per_1000_objects"`

	// PutPer1000Requests is the per-PUT/COPY/POST request charge, USD per
	// 1,000 requests. Used by the Compare view to estimate the one-time
	// upload cost for the objects that exist in a run.
	PutPer1000Requests float64 `json:"put_per_1000_requests"`

	// StandardPricePerGB is used for Glacier index overhead calculation.
	StandardPricePerGB float64 `json:"standard_price_per_gb"`
}

// tierFlags is a bit set of cost-relevant tier capabilities.
type tierFlags uint8

const (
	flagMinObjectSize tierFlags = 1 << iota
	flagMonitoringCost
	flagGlacierOverhead
)

// tierCapabilities is the single source of truth for which tiers
// trigger which surcharges. A typo here surfaces in the tests for
// TierHas* below (each predicate asserts the full positive set).
//
//nolint:gochecknoglobals // immutable capability table
var tierCapabilities = map[string]tierFlags{
	"STANDARD_IA":                         flagMinObjectSize,
	"ONEZONE_IA":                          flagMinObjectSize,
	"GLACIER_IR":                          flagMinObjectSize,
	"GLACIER":                             flagGlacierOverhead,
	"DEEP_ARCHIVE":                        flagGlacierOverhead,
	"INTELLIGENT_TIERING_FREQUENT":        flagMonitoringCost,
	"INTELLIGENT_TIERING_INFREQUENT":      flagMonitoringCost,
	"INTELLIGENT_TIERING_ARCHIVE_INSTANT": flagMonitoringCost,
	"INTELLIGENT_TIERING_ARCHIVE":         flagMonitoringCost | flagGlacierOverhead,
	"INTELLIGENT_TIERING_DEEP_ARCHIVE":    flagMonitoringCost | flagGlacierOverhead,
}

// TierHasMinObjectSize reports whether a tier bills objects smaller
// than 128 KiB as if they were 128 KiB.
func TierHasMinObjectSize(tier string) bool {
	return tierCapabilities[tier]&flagMinObjectSize != 0
}

// TierHasMonitoringCost reports whether a tier incurs the Intelligent-
// Tiering per-object monitoring fee.
func TierHasMonitoringCost(tier string) bool {
	return tierCapabilities[tier]&flagMonitoringCost != 0
}

// TierHasGlacierOverhead reports whether a tier carries per-object
// Glacier metadata overhead: 32 KiB at the tier's own rate plus 8 KiB
// at the Standard rate.
func TierHasGlacierOverhead(tier string) bool {
	return tierCapabilities[tier]&flagGlacierOverhead != 0
}

// DefaultUSEast1PerGB is the canonical PerGBMonth map. Kept as a
// package var so DefaultUSEast1Prices can clone it instead of
// allocating a fresh map literal on every call.
//
//nolint:gochecknoglobals // immutable default price table
var defaultUSEast1PerGB = map[string]float64{
	"STANDARD":           priceStandard,
	"STANDARD_IA":        priceStandardIA,
	"ONEZONE_IA":         priceOneZoneIA,
	"REDUCED_REDUNDANCY": priceReducedRedundancy,

	"GLACIER_IR":   priceGlacierIR,
	"GLACIER":      priceGlacier,
	"DEEP_ARCHIVE": priceDeepArchive,

	"INTELLIGENT_TIERING_FREQUENT":        priceITFrequent,
	"INTELLIGENT_TIERING_INFREQUENT":      priceITInfrequent,
	"INTELLIGENT_TIERING_ARCHIVE_INSTANT": priceITArchiveInstant,
	"INTELLIGENT_TIERING_ARCHIVE":         priceITArchive,
	"INTELLIGENT_TIERING_DEEP_ARCHIVE":    priceITDeepArchive,
	"INTELLIGENT_TIERING_FREQUENT_SMALL":  priceITFrequentSmall,

	"EXPRESS_ONEZONE": priceExpressOneZone,

	// OUTPOSTS and SNOW have no entry: AWS bills them by provisioned
	// capacity, not per GB stored, so their bytes add no storage cost.
}

// DefaultUSEast1Prices returns the baked-in US-East-1 price table. The
// per-tier rates and surcharges are sourced from:
//   - https://aws.amazon.com/s3/pricing/
//   - https://aws.amazon.com/s3/storage-classes/intelligent-tiering/
func DefaultUSEast1Prices() PriceTable {
	return PriceTable{
		PerGBMonth:               maps.Clone(defaultUSEast1PerGB),
		MonitoringPer1000Objects: monitoringPer1000Objects,
		PutPer1000Requests:       putPer1000Requests,
		StandardPricePerGB:       priceStandard,
	}
}

// LoadPriceTable loads a price table from a JSON file.
func LoadPriceTable(path string) (PriceTable, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return PriceTable{}, fmt.Errorf("read price table: %w", err)
	}

	var pt PriceTable
	if err := json.Unmarshal(data, &pt); err != nil {
		return PriceTable{}, fmt.Errorf("parse price table: %w", err)
	}

	return pt, nil
}

// CostResult contains the estimated monthly storage costs with detailed breakdown.
type CostResult struct {
	PerTierMicrodollars         map[string]uint64
	TotalMicrodollars           uint64
	MonitoringMicrodollars      uint64
	MinObjectSizeMicrodollars   uint64
	GlacierOverheadMicrodollars uint64
}

// ComputeMonthlyCost calculates the monthly storage cost for a tier breakdown.
// This is a simplified calculation using average object size assumptions.
// For accurate minimum object size and monitoring calculations, use ComputeMonthlyCostDetailed.
func ComputeMonthlyCost(breakdown []format.TierBreakdown, pt PriceTable) CostResult {
	result := CostResult{
		PerTierMicrodollars: make(map[string]uint64, len(breakdown)),
	}

	for _, tb := range breakdown {
		c, ok := computeTierCost(tb, pt)
		if !ok {
			continue
		}
		result.MinObjectSizeMicrodollars += c.minSize
		result.MonitoringMicrodollars += c.monitoring
		result.GlacierOverheadMicrodollars += c.glacier
		result.PerTierMicrodollars[tb.TierName] = c.tierTotal
		result.TotalMicrodollars += c.tierTotal
	}

	// Monitoring costs feed the global total, not the per-tier slice
	// (the IT monitoring fee spans multiple tiers).
	result.TotalMicrodollars += result.MonitoringMicrodollars

	return result
}

// MonthlyTotalMicrodollars is ComputeMonthlyCost(breakdown, pt).TotalMicrodollars
// without building the per-tier map, for callers that price many
// prefixes and need only the total (sorting by cost).
func MonthlyTotalMicrodollars(breakdown []format.TierBreakdown, pt PriceTable) uint64 {
	var total uint64
	for _, tb := range breakdown {
		if c, ok := computeTierCost(tb, pt); ok {
			total += c.tierTotal + c.monitoring
		}
	}

	return total
}

// tierCost is one tier's share of a monthly cost. TierTotal is storage,
// minimum-size penalty and Glacier overhead; monitoring is billed on
// top of it.
type tierCost struct {
	tierTotal, minSize, monitoring, glacier uint64
}

// computeTierCost prices one tier; false when pt has no price for it.
func computeTierCost(tb format.TierBreakdown, pt PriceTable) (tierCost, bool) {
	price, ok := pt.PerGBMonth[tb.TierName]
	if !ok {
		return tierCost{}, false
	}

	return priceTier(tb, price, tierCapabilities[tb.TierName], pt.MonitoringPer1000Objects, pt.StandardPricePerGB), true
}

// priceTier is one tier's cost at price (per GB-month) with the given
// surcharge flags. ComputeMonthlyCost and Compiled share it, so they
// return bit-identical totals.
func priceTier(tb format.TierBreakdown, price float64, flags tierFlags, monitoringPer1000, standardPerGB float64) tierCost {
	// Base storage cost.
	gbFrac := float64(tb.Bytes) / float64(bytesPerGB)
	storageMicrodollars := microdollarsFromFloat(gbFrac * price)

	// Average object size for this tier.
	var avgObjectSize uint64
	if tb.ObjectCount > 0 {
		avgObjectSize = tb.Bytes / tb.ObjectCount
	}

	var c tierCost
	// Minimum object size penalty for applicable tiers.
	if flags&flagMinObjectSize != 0 && avgObjectSize < minObjectSizeBytes && avgObjectSize > 0 {
		// Each object is charged as 128 KiB.
		additionalBytes := (minObjectSizeBytes - avgObjectSize) * tb.ObjectCount
		additionalGB := float64(additionalBytes) / float64(bytesPerGB)
		c.minSize = microdollarsFromFloat(additionalGB * price)
	}

	// Intelligent-Tiering monitoring cost. Every object in a
	// monitored tier is billable; objects < 128 KiB are pre-
	// segregated into INTELLIGENT_TIERING_FREQUENT_SMALL by the
	// ingest classifier and therefore never reach this branch.
	if flags&flagMonitoringCost != 0 && monitoringPer1000 > 0 {
		c.monitoring = microdollarsFromFloat(float64(tb.ObjectCount) / requestsPerThousand * monitoringPer1000)
	}

	// Glacier metadata overhead.
	if flags&flagGlacierOverhead != 0 && tb.ObjectCount > 0 {
		// 32 KiB at Glacier rate per object.
		glacierOverheadGB := float64(tb.ObjectCount*glacierMetadataOverheadBytes) / float64(bytesPerGB)
		c.glacier = microdollarsFromFloat(glacierOverheadGB * price)

		// 8 KiB at Standard rate per object.
		indexOverheadGB := float64(tb.ObjectCount*glacierIndexOverheadBytes) / float64(bytesPerGB)
		c.glacier += microdollarsFromFloat(indexOverheadGB * standardPerGB)
	}

	c.tierTotal = storageMicrodollars + c.minSize + c.glacier

	return c
}

// Compiled is a PriceTable resolved per tier ID once, so pricing a
// breakdown indexes an array instead of hashing each tier's name into
// the price and surcharge maps: sorting by cost prices every child of a
// level.
type Compiled struct {
	tiers             [tiers.NumTiers]compiledTier
	monitoringPer1000 float64
	standardPerGB     float64
}

type compiledTier struct {
	price float64
	flags tierFlags
	ok    bool
}

// Compile resolves pt for every tier ID. A breakdown's tier names are
// the tiers package's canonical names for their IDs (an index's tier
// manifest is written from it), so pricing by ID equals pricing by name.
func Compile(pt PriceTable) *Compiled {
	c := &Compiled{monitoringPer1000: pt.MonitoringPer1000Objects, standardPerGB: pt.StandardPricePerGB}
	for _, info := range tiers.AllTiers() {
		if int(info.ID) >= len(c.tiers) {
			continue
		}
		price, ok := pt.PerGBMonth[info.Name]
		c.tiers[info.ID] = compiledTier{price: price, flags: tierCapabilities[info.Name], ok: ok}
	}

	return c
}

// MonthlyTotal is MonthlyTotalMicrodollars(breakdown, pt) for the
// table c was compiled from, without a map lookup per tier.
func (c *Compiled) MonthlyTotal(breakdown []format.TierBreakdown) uint64 {
	var total uint64
	for _, tb := range breakdown {
		if int(tb.TierID) >= len(c.tiers) {
			continue
		}
		t := &c.tiers[tb.TierID]
		if !t.ok {
			continue
		}
		cost := priceTier(tb, t.price, t.flags, c.monitoringPer1000, c.standardPerGB)
		total += cost.tierTotal + cost.monitoring
	}

	return total
}

// ComputePutCost returns the one-time PUT/COPY/POST charge for ingesting
// objectCount objects, in microdollars. Used by the Compare view to
// surface the upload cost of a run alongside its monthly storage cost.
func ComputePutCost(objectCount uint64, pt PriceTable) uint64 {
	if pt.PutPer1000Requests <= 0 || objectCount == 0 {
		return 0
	}

	return microdollarsFromFloat(float64(objectCount) / requestsPerThousand * pt.PutPer1000Requests)
}

// FormatCost formats a cost in microdollars for display.
//
//   - 0                       → "$0.00"
//   - 0 < c < $0.01           → "<$0.01"
//   - $0.01 ≤ c < $1,000      → "$X.XX" (ceiling to next cent)
//   - $1,000 ≤ c < $1M        → "$X.YK"
//   - $1M ≤ c < $1B           → "$X.YM"
//   - c ≥ $1B                 → "$X.YB"
//
// K/M/B suffixes use one decimal, round-half-away-from-zero. The unit is chosen
// after rounding, so $999,999.96 reads "$1.0M", not "$1000.0K", and a cost that
// rounds up to $1,000.00 reads "$1.0K". B is the top suffix.
func FormatCost(microdollars uint64) string {
	const (
		microsPerCent    = uint64(10_000)
		microsPerDollar  = uint64(microdollarsPerDollar)
		thousand         = 1_000.0
		centsPerDollar   = 100
		centsPerThousand = thousand * centsPerDollar
	)

	if microdollars == 0 {
		return "$0.00"
	}
	if microdollars < microsPerCent {
		return "<$0.01"
	}

	cents := (microdollars + microsPerCent - 1) / microsPerCent
	if cents < centsPerThousand {
		return fmt.Sprintf("$%d.%02d", cents/centsPerDollar, cents%centsPerDollar)
	}

	dollars := float64(microdollars) / float64(microsPerDollar)
	unit := thousand
	for _, suffix := range [...]string{"K", "M"} {
		if r := roundHalfAway(dollars/unit, 1); r < thousand {
			return fmt.Sprintf("$%.1f%s", r, suffix)
		}
		unit *= thousand
	}

	return fmt.Sprintf("$%.1fB", roundHalfAway(dollars/unit, 1))
}

// roundHalfAway rounds x to decimals decimal places, half-away-from-zero.
func roundHalfAway(x float64, decimals int) float64 {
	factor := math.Pow(10, float64(decimals))

	return math.Round(x*factor) / factor
}

// microdollarsFromFloat converts a non-negative dollar amount to its
// microdollar uint64 representation. Negative inputs — either from a
// corrupted price table or from FP noise that produced a tiny-negative
// intermediate — would otherwise wrap to a value near math.MaxUint64
// when cast through uint64; clamp them to zero instead.
func microdollarsFromFloat(dollars float64) uint64 {
	if dollars <= 0 {
		return 0
	}

	return uint64(dollars * microdollarsPerDollar)
}
