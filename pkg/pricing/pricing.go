// Package pricing provides cost estimation for S3 storage tiers.
package pricing

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"slices"
	"strings"

	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

const (
	bytesPerGB = 1024 * 1024 * 1024
	bytesPerKB = 1024

	// What a small object of Standard-IA, One Zone-IA or Glacier
	// Instant Retrieval is billed as.
	minObjectSizeBytes = tiers.SmallObjectThresholdBytes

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

const microdollarsPerCent = microdollarsPerDollar / 100

// requestsPerThousand is the unit the AWS request-rate fields are
// quoted in (e.g. monitoring fee per 1,000 objects).
const requestsPerThousand = 1000.0

// PriceTable contains comprehensive S3 pricing information.
type PriceTable struct {
	// Name says what the prices are, for people.
	Name string `json:"name,omitempty"`

	// PerGBMonth maps tier names to USD per GB per month for storage. A
	// small tier without an entry takes its parent tier's price.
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
	"STANDARD_IA_SMALL":                   flagMinObjectSize,
	"ONEZONE_IA_SMALL":                    flagMinObjectSize,
	"GLACIER_IR_SMALL":                    flagMinObjectSize,
	"GLACIER":                             flagGlacierOverhead,
	"DEEP_ARCHIVE":                        flagGlacierOverhead,
	"INTELLIGENT_TIERING_FREQUENT":        flagMonitoringCost,
	"INTELLIGENT_TIERING_INFREQUENT":      flagMonitoringCost,
	"INTELLIGENT_TIERING_ARCHIVE_INSTANT": flagMonitoringCost,
	"INTELLIGENT_TIERING_ARCHIVE":         flagMonitoringCost | flagGlacierOverhead,
	"INTELLIGENT_TIERING_DEEP_ARCHIVE":    flagMonitoringCost | flagGlacierOverhead,
}

// TierHasMinObjectSize reports whether a tier holds objects smaller
// than 128 KiB that are billed as 128 KiB.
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

	"STANDARD_IA_SMALL": priceStandardIA,
	"ONEZONE_IA_SMALL":  priceOneZoneIA,
	"GLACIER_IR_SMALL":  priceGlacierIR,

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
		Name:                     "us-east-1 list prices, 2025",
		PerGBMonth:               maps.Clone(defaultUSEast1PerGB),
		MonitoringPer1000Objects: monitoringPer1000Objects,
		PutPer1000Requests:       putPer1000Requests,
		StandardPricePerGB:       priceStandard,
	}
}

// ErrInvalidPriceTable is returned by LoadPriceTable for a file it can't
// take every price from.
var ErrInvalidPriceTable = errors.New("invalid price table")

// priceFile is a price table's JSON, telling a null price from a zero one.
type priceFile struct {
	PriceTable

	PerGBMonth map[string]*float64 `json:"per_gb_month"`
}

// LoadPriceTable loads a price table from a JSON file. It refuses what
// would leave a price out unsaid: an unknown field or storage class, a
// null or negative price, no prices, or anything after the table.
func LoadPriceTable(path string) (PriceTable, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return PriceTable{}, fmt.Errorf("read price table: %w", err)
	}

	var f priceFile
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return PriceTable{}, fmt.Errorf("parse price table: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return PriceTable{}, fmt.Errorf("%w: more after the table's closing brace", ErrInvalidPriceTable)
	}

	return f.table()
}

func (f *priceFile) table() (PriceTable, error) {
	pt := f.PriceTable
	if len(f.PerGBMonth) == 0 {
		return PriceTable{}, fmt.Errorf("%w: per_gb_month has no prices", ErrInvalidPriceTable)
	}
	known := map[string]bool{}
	for _, info := range tiers.AllTiers() {
		known[info.Name] = true
	}
	pt.PerGBMonth = make(map[string]float64, len(f.PerGBMonth))
	for _, class := range slices.Sorted(maps.Keys(f.PerGBMonth)) {
		price := f.PerGBMonth[class]
		switch {
		case !known[class]:
			return PriceTable{}, fmt.Errorf("%w: per_gb_month has an unknown storage class %q (known: %s)",
				ErrInvalidPriceTable, class, strings.Join(slices.Sorted(maps.Keys(known)), ", "))
		case price == nil || !validPrice(*price):
			return PriceTable{}, fmt.Errorf("%w: per_gb_month's %q is not a price of 0 or more", ErrInvalidPriceTable, class)
		}
		pt.PerGBMonth[class] = *price
	}
	for _, p := range []struct {
		field string
		price float64
	}{
		{"monitoring_per_1000_objects", pt.MonitoringPer1000Objects},
		{"put_per_1000_requests", pt.PutPer1000Requests},
		{"standard_price_per_gb", pt.StandardPricePerGB},
	} {
		if !validPrice(p.price) {
			return PriceTable{}, fmt.Errorf("%w: %s is not a price of 0 or more", ErrInvalidPriceTable, p.field)
		}
	}

	return pt, nil
}

// validPrice is false for a negative, infinite or NaN price.
func validPrice(p float64) bool { return p >= 0 && !math.IsInf(p, 1) }

// CostResult is an estimated monthly cost. The tiers' costs include
// their surcharges and sum to the total; the surcharge fields say how
// much of it each surcharge is.
type CostResult struct {
	PerTierMicrodollars map[string]uint64
	// Unpriced lists the tiers with objects that the price table has no
	// price for; they are in neither PerTierMicrodollars nor the total.
	Unpriced                    []string
	TotalMicrodollars           uint64
	MonitoringMicrodollars      uint64
	MinObjectSizeMicrodollars   uint64
	GlacierOverheadMicrodollars uint64
}

// ComputeMonthlyCost calculates the monthly storage cost for a tier
// breakdown.
func ComputeMonthlyCost(breakdown []format.TierBreakdown, pt PriceTable) CostResult {
	result := CostResult{
		PerTierMicrodollars: make(map[string]uint64, len(breakdown)),
	}

	for _, tb := range breakdown {
		c, ok := computeTierCost(tb, pt)
		if !ok {
			if tb.ObjectCount > 0 {
				result.Unpriced = append(result.Unpriced, tb.TierID.Name())
			}

			continue
		}
		result.MinObjectSizeMicrodollars += c.minSize
		result.MonitoringMicrodollars += c.monitoring
		result.GlacierOverheadMicrodollars += c.glacier
		result.PerTierMicrodollars[tb.TierID.Name()] = c.tierTotal
		result.TotalMicrodollars += c.tierTotal
	}

	return result
}

// MonthlyTotalMicrodollars is ComputeMonthlyCost(breakdown, pt).TotalMicrodollars
// without building the per-tier map, for callers that price many
// prefixes and need only the total (sorting by cost).
func MonthlyTotalMicrodollars(breakdown []format.TierBreakdown, pt PriceTable) uint64 {
	var total uint64
	for _, tb := range breakdown {
		if c, ok := computeTierCost(tb, pt); ok {
			total += c.tierTotal
		}
	}

	return total
}

// tierCost is one tier's share of a monthly cost: tierTotal is its
// storage and every surcharge.
type tierCost struct {
	tierTotal, minSize, monitoring, glacier uint64
}

// tierPrice returns pt's price for tier, a small tier's falling back to
// its parent's.
func tierPrice(pt PriceTable, tier string) (float64, bool) {
	if price, ok := pt.PerGBMonth[tier]; ok {
		return price, true
	}
	price, ok := pt.PerGBMonth[smallTierParent[tier]]

	return price, ok
}

// smallTierParent maps a small tier's name to its parent's.
//
//nolint:gochecknoglobals // immutable lookup table
var smallTierParent = func() map[string]string {
	all := tiers.AllTiers()
	parents := map[string]string{}
	for _, info := range all {
		if parent, ok := tiers.SmallParent(info.ID); ok {
			parents[info.Name] = all[parent].Name
		}
	}

	return parents
}()

// computeTierCost prices one tier; false when pt has no price for it.
func computeTierCost(tb format.TierBreakdown, pt PriceTable) (tierCost, bool) {
	price, ok := tierPrice(pt, tb.TierID.Name())
	if !ok {
		return tierCost{}, false
	}

	return priceTier(tb, price, tierCapabilities[tb.TierID.Name()], pt.MonitoringPer1000Objects, pt.StandardPricePerGB), true
}

// priceTier is one tier's cost at price (per GB-month) with the given
// surcharge flags. ComputeMonthlyCost and Compiled share it, so they
// return bit-identical totals.
func priceTier(tb format.TierBreakdown, price float64, flags tierFlags, monitoringPer1000, standardPerGB float64) tierCost {
	// Base storage cost.
	gbFrac := float64(tb.Bytes) / float64(bytesPerGB)
	storageMicrodollars := microdollarsFromFloat(gbFrac * price)

	var c tierCost
	if flags&flagMinObjectSize != 0 {
		billedGB := float64(tb.ObjectCount) * float64(minObjectSizeBytes) / float64(bytesPerGB)
		c.minSize = max(microdollarsFromFloat(billedGB*price), storageMicrodollars) - storageMicrodollars
	}

	// Every object in a monitored tier is billed: ingest puts those
	// under 128 KiB in INTELLIGENT_TIERING_FREQUENT_SMALL.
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

	c.tierTotal = storageMicrodollars + c.minSize + c.glacier + c.monitoring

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
		price, ok := tierPrice(pt, info.Name)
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
		total += priceTier(tb, t.price, t.flags, c.monitoringPer1000, c.standardPerGB).tierTotal
	}

	return total
}

// Unpriced lists the breakdowns' tiers with objects that the table has no
// price for, each once, in tier order: their totals leave those out.
func (c *Compiled) Unpriced(breakdowns ...[]format.TierBreakdown) []string {
	var names [tiers.NumTiers]string
	for _, b := range breakdowns {
		for _, tb := range b {
			if tb.ObjectCount > 0 && int(tb.TierID) < len(c.tiers) && !c.tiers[tb.TierID].ok {
				names[tb.TierID] = tb.TierID.Name()
			}
		}
	}

	return slices.DeleteFunc(names[:], func(n string) bool { return n == "" })
}

// Priced reports whether the table has a price for any of breakdown's
// tiers.
func (c *Compiled) Priced(breakdown []format.TierBreakdown) bool {
	return slices.ContainsFunc(breakdown, func(tb format.TierBreakdown) bool {
		return int(tb.TierID) < len(c.tiers) && c.tiers[tb.TierID].ok
	})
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

// FormatCost formats a cost in microdollars for display: in cents,
// rounded up, below $10,000 ("$1,234.57"; "<$0.01" for less than one)
// and in whole dollars, rounded, from there ("$12,346").
func FormatCost(microdollars uint64) string {
	const centsBelow = 10_000 * microdollarsPerDollar
	switch {
	case microdollars == 0:
		return "$0.00"
	case microdollars < microdollarsPerCent:
		return "<$0.01"
	case microdollars > centsBelow-microdollarsPerCent:
		return "$" + humanfmt.Grouped(microdollars/microdollarsPerDollar+microdollars%microdollarsPerDollar*2/microdollarsPerDollar)
	}
	cents := (microdollars + microdollarsPerCent - 1) / microdollarsPerCent
	const centsPerDollar = microdollarsPerDollar / microdollarsPerCent

	return fmt.Sprintf("$%s.%02d", humanfmt.Grouped(cents/centsPerDollar), cents%centsPerDollar)
}

// FormatCostExact formats a cost in microdollars to its last nonzero
// digit, and at least in cents ("$1,234.5601").
func FormatCostExact(microdollars uint64) string {
	fraction := fmt.Sprintf("%06d", microdollars%microdollarsPerDollar)
	fraction = fraction[:2] + strings.TrimRight(fraction[2:], "0")

	return "$" + humanfmt.Grouped(microdollars/microdollarsPerDollar) + "." + fraction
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
