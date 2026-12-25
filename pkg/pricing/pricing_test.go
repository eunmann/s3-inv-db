package pricing_test

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/google/go-cmp/cmp"
)

// TestComputeMonthlyCost_NegativePriceDoesNotWrap guards against a
// uint64 wrap when a malformed price table feeds a negative price into
// the float-to-microdollars conversion. Uint64(negative_float) wraps to
// a value near math.MaxUint64 and used to surface as a wildly inflated
// cost. Negative prices must clamp to zero, not explode.
func TestComputeMonthlyCost_NegativePriceDoesNotWrap(t *testing.T) {
	pt := pricing.PriceTable{
		PerGBMonth: map[string]float64{
			"STANDARD": -0.023, // corrupted price
		},
	}
	breakdown := []format.TierBreakdown{
		{
			TierID:      tiers.Standard,
			TierName:    "STANDARD",
			Bytes:       1024 * 1024 * 1024,
			ObjectCount: 10,
		},
	}

	cost := pricing.ComputeMonthlyCost(breakdown, pt)

	// 23 cents of "real" cost; a wrap would put the total near
	// math.MaxUint64 (~1.8e19). Anything above ~1e18 is the wrap.
	const wrapFloor = uint64(1) << 60
	if cost.TotalMicrodollars >= wrapFloor {
		t.Errorf("TotalMicrodollars = %d looks like a uint64 wrap (>=2^60); want clamped to 0", cost.TotalMicrodollars)
	}
}

func TestComputeMonthlyCost_StandardStorage(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices()

	// 1 GB of STANDARD storage with large objects (no penalties).
	breakdown := []format.TierBreakdown{
		{
			TierID:      tiers.Standard,
			TierName:    "STANDARD",
			Bytes:       1024 * 1024 * 1024, // 1 GB
			ObjectCount: 10,                 // 100MB average = well above 128KB
		},
	}

	cost := pricing.ComputeMonthlyCost(breakdown, pt)

	// Expected: 1 GB * $0.023/GB = $0.023 = 23000 microdollars.
	expectedMicrodollars := uint64(23000)
	if cost.TotalMicrodollars != expectedMicrodollars {
		t.Errorf("got %d microdollars, expected %d", cost.TotalMicrodollars, expectedMicrodollars)
	}

	if cost.MonitoringMicrodollars != 0 {
		t.Errorf("expected no monitoring cost for STANDARD, got %d", cost.MonitoringMicrodollars)
	}
	if cost.MinObjectSizeMicrodollars != 0 {
		t.Errorf("expected no min object size penalty for STANDARD, got %d", cost.MinObjectSizeMicrodollars)
	}
}

func TestComputeMonthlyCost_StandardIA_MinObjectSize(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices()

	breakdown := []format.TierBreakdown{
		{
			TierName:    "STANDARD_IA_SMALL",
			Bytes:       10 * 1024 * 1000,
			ObjectCount: 1000,
		},
	}

	cost := pricing.ComputeMonthlyCost(breakdown, pt)

	// 1000 objects billed as 128 KiB each at $0.0125 per GB.
	const want = 1525
	if cost.TotalMicrodollars != want {
		t.Errorf("total = %d microdollars, want %d", cost.TotalMicrodollars, want)
	}
	// Of it, 10,240,000 bytes cost 119.
	if cost.MinObjectSizeMicrodollars != want-119 {
		t.Errorf("minimum size surcharge = %d, want %d", cost.MinObjectSizeMicrodollars, want-119)
	}
}

// A prefix's cost is its children's costs plus its own objects', however
// large and small objects are spread over them.
func TestMonthlyTotal_ParentIsTheSumOfItsParts(t *testing.T) {
	compiled := pricing.Compile(pricing.DefaultUSEast1Prices())
	r := rand.New(rand.NewPCG(3, 4))
	for _, class := range []tiers.ID{tiers.StandardIA, tiers.OneZoneIA, tiers.GlacierIR, tiers.ITFrequent} {
		var total [tiers.NumTiers]format.TierBreakdown
		var parts uint64
		const children = 50
		for child := range children {
			var own [tiers.NumTiers]format.TierBreakdown
			for range 2000 {
				size := r.Uint64N(1 << 22)
				if child%2 == 0 {
					size = r.Uint64N(1 << 12) // zero-byte objects included
				}
				id := tiers.Resolve(class, size)
				for _, b := range []*format.TierBreakdown{&own[id], &total[id]} {
					b.TierID = id
					b.ObjectCount++
					b.Bytes += size
				}
			}
			parts += compiled.MonthlyTotal(own[:])
		}
		got := compiled.MonthlyTotal(total[:])
		// Each child rounds at most three amounts per tier down.
		if got < parts || got-parts > children*6 {
			t.Errorf("tier %d: parent costs %d microdollars, its parts %d", class, got, parts)
		}
	}
}

// A price table written before the small tiers existed prices them as
// their parent, and an explicit price wins.
func TestSmallTiersFallBackToTheParentPrice(t *testing.T) {
	small := []format.TierBreakdown{{TierID: tiers.StandardIASmall, TierName: "STANDARD_IA_SMALL", ObjectCount: 8192, Bytes: 0}}
	pt := pricing.PriceTable{PerGBMonth: map[string]float64{"STANDARD_IA": 2}}
	const gbAtTwoDollars = 2_000_000 // 8192 x 128 KiB is 1 GB
	if got := pricing.ComputeMonthlyCost(small, pt).TotalMicrodollars; got != gbAtTwoDollars {
		t.Errorf("without a price of its own: %d microdollars, want the parent's %d", got, gbAtTwoDollars)
	}
	if got := pricing.Compile(pt).MonthlyTotal(small); got != gbAtTwoDollars {
		t.Errorf("compiled, without a price of its own: %d microdollars, want the parent's %d", got, gbAtTwoDollars)
	}
	pt.PerGBMonth["STANDARD_IA_SMALL"] = 3
	if got := pricing.ComputeMonthlyCost(small, pt).TotalMicrodollars; got != 3_000_000 {
		t.Errorf("with its own price: %d microdollars, want 3000000", got)
	}
}

func TestComputeMonthlyCost_IntelligentTiering_Monitoring(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices()

	breakdown := []format.TierBreakdown{
		{
			TierName:    "INTELLIGENT_TIERING_FREQUENT",
			Bytes:       1024 * 1024 * 1000,
			ObjectCount: 1000,
		},
	}

	cost := pricing.ComputeMonthlyCost(breakdown, pt)

	expectedMonitoring := uint64(2500)
	if cost.MonitoringMicrodollars != expectedMonitoring {
		t.Errorf("got monitoring %d, expected %d", cost.MonitoringMicrodollars, expectedMonitoring)
	}

	if cost.TotalMicrodollars < cost.MonitoringMicrodollars {
		t.Error("total should include monitoring cost")
	}
}

func TestComputeMonthlyCost_IntelligentTiering_SmallObjectsAreUnmonitored(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices()

	breakdown := []format.TierBreakdown{
		{
			TierName:    "INTELLIGENT_TIERING_FREQUENT_SMALL",
			Bytes:       50 * 1024 * 1000,
			ObjectCount: 1000,
		},
	}

	cost := pricing.ComputeMonthlyCost(breakdown, pt)

	if cost.MonitoringMicrodollars != 0 {
		t.Errorf("small-IT monitoring cost = %d, want 0", cost.MonitoringMicrodollars)
	}
}

func TestComputeMonthlyCost_IntelligentTiering_MonitoringPerObject(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices()

	breakdown := []format.TierBreakdown{
		{TierName: "INTELLIGENT_TIERING_FREQUENT", Bytes: 200 * 1024 * 1024, ObjectCount: 2000},
	}
	cost := pricing.ComputeMonthlyCost(breakdown, pt)
	if cost.MonitoringMicrodollars != 5000 {
		t.Errorf("monitoring = %d, want 5000", cost.MonitoringMicrodollars)
	}
}

func TestComputePutCost(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices() // $0.005 per 1000 PUTs.
	cases := []struct {
		name  string
		count uint64
		want  uint64
	}{
		{"zero", 0, 0},
		{"one thousand", 1000, 5000},
		{"five thousand", 5_000, 25_000},
		{"odd count", 1234, uint64(float64(1234) / 1000.0 * 0.005 * 1_000_000)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := pricing.ComputePutCost(tc.count, pt); got != tc.want {
				t.Errorf("ComputePutCost(%d) = %d, want %d", tc.count, got, tc.want)
			}
		})
	}
}

func TestComputeMonthlyCost_Glacier_Overhead(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices()

	breakdown := []format.TierBreakdown{
		{
			TierName:    "GLACIER",
			Bytes:       100 * 1024 * 1024,
			ObjectCount: 100,
		},
	}

	cost := pricing.ComputeMonthlyCost(breakdown, pt)

	if cost.GlacierOverheadMicrodollars == 0 {
		t.Error("expected glacier overhead for GLACIER objects")
	}
}

func TestComputeMonthlyCost_DeepArchive_Overhead(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices()

	breakdown := []format.TierBreakdown{
		{
			TierName:    "DEEP_ARCHIVE",
			Bytes:       1024 * 1024 * 1024,
			ObjectCount: 1000,
		},
	}

	cost := pricing.ComputeMonthlyCost(breakdown, pt)

	if cost.GlacierOverheadMicrodollars == 0 {
		t.Error("expected glacier overhead for DEEP_ARCHIVE objects")
	}
}

func TestComputeMonthlyCost_MultipleTiers(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices()

	breakdown := []format.TierBreakdown{
		{TierName: "STANDARD", Bytes: 1024 * 1024 * 1024, ObjectCount: 100},
		{TierName: "DEEP_ARCHIVE", Bytes: 1024 * 1024 * 1024, ObjectCount: 1000},
		{TierName: "INTELLIGENT_TIERING_FREQUENT", Bytes: 1024 * 1024 * 1024, ObjectCount: 1000},
	}

	cost := pricing.ComputeMonthlyCost(breakdown, pt)

	if _, ok := cost.PerTierMicrodollars["STANDARD"]; !ok {
		t.Error("expected STANDARD in per-tier costs")
	}
	if _, ok := cost.PerTierMicrodollars["DEEP_ARCHIVE"]; !ok {
		t.Error("expected DEEP_ARCHIVE in per-tier costs")
	}

	perTierSum := uint64(0)
	for _, v := range cost.PerTierMicrodollars {
		perTierSum += v
	}
	if cost.TotalMicrodollars != perTierSum {
		t.Errorf("total %d != per-tier sum %d", cost.TotalMicrodollars, perTierSum)
	}
}

func TestComputeMonthlyCost_UnknownTier(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices()

	breakdown := []format.TierBreakdown{
		{TierName: "UNKNOWN_TIER", Bytes: 1024 * 1024 * 1024, ObjectCount: 100},
	}

	cost := pricing.ComputeMonthlyCost(breakdown, pt)

	if cost.TotalMicrodollars != 0 {
		t.Errorf("expected 0 for unknown tier, got %d", cost.TotalMicrodollars)
	}
}

// EXPRESS_ONEZONE is billed per GB with no surcharge; OUTPOSTS and SNOW
// are capacity-priced and left out of the estimate.
func TestComputeMonthlyCost_NewStorageClasses(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices()
	breakdown := []format.TierBreakdown{
		{TierID: tiers.ExpressOneZone, TierName: "EXPRESS_ONEZONE", Bytes: 1 << 30, ObjectCount: 1000},
		{TierID: tiers.Outposts, TierName: "OUTPOSTS", Bytes: 1 << 30, ObjectCount: 1000},
		{TierID: tiers.Snow, TierName: "SNOW", Bytes: 1 << 30, ObjectCount: 1000},
	}
	cost := pricing.ComputeMonthlyCost(breakdown, pt)
	const want = 110_000 // 1 GB at $0.11
	if got := cost.PerTierMicrodollars["EXPRESS_ONEZONE"]; got != want {
		t.Errorf("EXPRESS_ONEZONE = %d microdollars, want %d", got, want)
	}
	for _, name := range []string{"OUTPOSTS", "SNOW"} {
		if got, ok := cost.PerTierMicrodollars[name]; ok {
			t.Errorf("%s priced at %d microdollars, want no entry", name, got)
		}
	}
	if want := []string{"OUTPOSTS", "SNOW"}; !slices.Equal(cost.Unpriced, want) {
		t.Errorf("unpriced tiers = %v, want %v", cost.Unpriced, want)
	}
	if cost.TotalMicrodollars != want {
		t.Errorf("total = %d, want %d", cost.TotalMicrodollars, want)
	}
	if got := pricing.Compile(pt).MonthlyTotal(breakdown); got != want {
		t.Errorf("Compiled.MonthlyTotal = %d, want %d", got, want)
	}
}

func TestComputeMonthlyCost_ZeroBytes(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices()

	breakdown := []format.TierBreakdown{
		{TierName: "STANDARD", Bytes: 0, ObjectCount: 0},
	}

	cost := pricing.ComputeMonthlyCost(breakdown, pt)

	if cost.TotalMicrodollars != 0 {
		t.Errorf("expected 0 for zero bytes, got %d", cost.TotalMicrodollars)
	}
}

func TestFormatCost(t *testing.T) {
	tests := []struct {
		name         string
		want         string
		microdollars uint64
	}{
		{name: "zero", microdollars: 0, want: "$0.00"},
		{name: "sub-penny, just-above-zero", microdollars: 1, want: "<$0.01"},
		{name: "sub-penny, just-below-cent", microdollars: 9_999, want: "<$0.01"},
		{name: "exactly one cent", microdollars: 10_000, want: "$0.01"},
		{name: "between cents rounds up", microdollars: 10_001, want: "$0.02"},
		{name: "$0.99", microdollars: 990_000, want: "$0.99"},
		{name: "$0.999 rounds up to $1.00", microdollars: 999_000, want: "$1.00"},
		{name: "$1 even", microdollars: 1_000_000, want: "$1.00"},
		{name: "$5.50", microdollars: 5_500_000, want: "$5.50"},
		{name: "$50.12 even", microdollars: 50_120_000, want: "$50.12"},
		{name: "$50.121 rounds to $50.13", microdollars: 50_121_000, want: "$50.13"},
		{name: "$999.99", microdollars: 999_990_000, want: "$999.99"},
		{name: "$1,000 keeps its cents", microdollars: 1_000_000_000, want: "$1,000.00"},
		{name: "$3,012.345", microdollars: 3_012_345_000, want: "$3,012.35"},
		{name: "$9,999.99", microdollars: 9_999_990_000, want: "$9,999.99"},
		{name: "cents that would round up to $10,000", microdollars: 9_999_990_001, want: "$10,000"},
		{name: "$12,345.49 rounds down", microdollars: 12_345_490_000, want: "$12,345"},
		{name: "$12,345.50 rounds up", microdollars: 12_345_500_000, want: "$12,346"},
		{name: "$1,234,567", microdollars: 1_234_567_000_000, want: "$1,234,567"},
		{name: "the largest", microdollars: math.MaxUint64, want: "$18,446,744,073,710"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := pricing.FormatCost(tt.microdollars)
			if got != tt.want {
				t.Errorf("FormatCost(%d) = %q, want %q", tt.microdollars, got, tt.want)
			}
		})
	}
}

func TestFormatCostExact(t *testing.T) {
	for micros, want := range map[uint64]string{
		0: "$0.00", 1: "$0.000001", 4_300: "$0.0043", 500_000: "$0.50", 12_345_678_901: "$12,345.678901", 20_000_000_000: "$20,000.00",
	} {
		if got := pricing.FormatCostExact(micros); got != want {
			t.Errorf("FormatCostExact(%d) = %q, want %q", micros, got, want)
		}
	}
}

func TestLoadPriceTable(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "prices.json")

	original := pricing.PriceTable{
		PerGBMonth: map[string]float64{
			"STANDARD":     0.023,
			"DEEP_ARCHIVE": 0.001,
		},
		MonitoringPer1000Objects: 0.0025,
		StandardPricePerGB:       0.023,
	}
	data, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	loaded, err := pricing.LoadPriceTable(path)
	if err != nil {
		t.Fatalf("LoadPriceTable failed: %v", err)
	}

	if loaded.PerGBMonth["STANDARD"] != 0.023 {
		t.Errorf("STANDARD price: got %f, want 0.023", loaded.PerGBMonth["STANDARD"])
	}
	if loaded.MonitoringPer1000Objects != 0.0025 {
		t.Errorf("Monitoring: got %f, want 0.0025", loaded.MonitoringPer1000Objects)
	}
}

func TestLoadPriceTable_NotExists(t *testing.T) {
	_, err := pricing.LoadPriceTable("/nonexistent/path/prices.json")
	if err == nil {
		t.Error("expected error for missing file")
	}
}

func TestDefaultUSEast1Prices_Complete(t *testing.T) {
	pt := pricing.DefaultUSEast1Prices()

	expectedTiers := []string{
		"STANDARD",
		"STANDARD_IA",
		"ONEZONE_IA",
		"GLACIER_IR",
		"GLACIER",
		"DEEP_ARCHIVE",
		"REDUCED_REDUNDANCY",
		"INTELLIGENT_TIERING_FREQUENT",
		"INTELLIGENT_TIERING_INFREQUENT",
		"INTELLIGENT_TIERING_ARCHIVE_INSTANT",
		"INTELLIGENT_TIERING_ARCHIVE",
		"INTELLIGENT_TIERING_DEEP_ARCHIVE",
		"INTELLIGENT_TIERING_FREQUENT_SMALL",
		"EXPRESS_ONEZONE",
		"STANDARD_IA_SMALL",
		"ONEZONE_IA_SMALL",
		"GLACIER_IR_SMALL",
	}

	for _, tier := range expectedTiers {
		if _, ok := pt.PerGBMonth[tier]; !ok {
			t.Errorf("missing price for tier %s", tier)
		}
	}
	for _, tier := range []string{"OUTPOSTS", "SNOW"} {
		if price, ok := pt.PerGBMonth[tier]; ok {
			t.Errorf("capacity-priced tier %s has per-GB price %v, want none", tier, price)
		}
	}
	if len(pt.PerGBMonth) != len(expectedTiers) {
		t.Errorf("default table prices %d tiers, want %d", len(pt.PerGBMonth), len(expectedTiers))
	}

	if pt.MonitoringPer1000Objects == 0 {
		t.Error("expected non-zero monitoring cost")
	}

	if pt.StandardPricePerGB == 0 {
		t.Error("expected non-zero standard price for overhead")
	}
}

func TestLoadPriceTable_InvalidJSON(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "invalid.json")

	if err := os.WriteFile(path, []byte("not valid json"), 0o600); err != nil {
		t.Fatalf("failed to write test file: %v", err)
	}

	_, err := pricing.LoadPriceTable(path)
	if err == nil {
		t.Error("expected error for invalid JSON")
	}
}

// TestLoadPriceTable_Refuses: anything in the file that would leave a
// price out or make one up is refused, by name.
func TestLoadPriceTable_Refuses(t *testing.T) {
	for name, tc := range map[string]struct{ data, names string }{
		"unknown field":         {`{"per_gb_month":{"STANDARD":0.023},"monitoring_per_1000":0.1}`, "monitoring_per_1000"},
		"misspelt price map":    {`{"per_gb_mnth":{"STANDARD":0.023}}`, "per_gb_mnth"},
		"unknown storage class": {`{"per_gb_month":{"STANDARD":0.023,"STANDRAD_IA":0.0125}}`, "STANDRAD_IA"},
		"lower-case class":      {`{"per_gb_month":{"standard":0.023}}`, "standard"},
		"negative price":        {`{"per_gb_month":{"STANDARD":0.023,"GLACIER":-0.0036}}`, "GLACIER"},
		"null price":            {`{"per_gb_month":{"STANDARD":null}}`, "STANDARD"},
		"price out of range":    {`{"per_gb_month":{"STANDARD":1e999}}`, "1e999"},
		"negative monitoring":   {`{"per_gb_month":{"STANDARD":0.023},"monitoring_per_1000_objects":-1}`, "monitoring_per_1000_objects"},
		"negative PUT":          {`{"per_gb_month":{"STANDARD":0.023},"put_per_1000_requests":-1}`, "put_per_1000_requests"},
		"negative overhead":     {`{"per_gb_month":{"STANDARD":0.023},"standard_price_per_gb":-1}`, "standard_price_per_gb"},
		"no prices":             {`{"name":"mine"}`, "per_gb_month"},
		"empty price map":       {`{"per_gb_month":{}}`, "per_gb_month"},
		"trailing value":        {`{"per_gb_month":{"STANDARD":0.023}} {}`, "after"},
		"trailing garbage":      {`{"per_gb_month":{"STANDARD":0.023}}]`, "after"},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "prices.json")
			if err := os.WriteFile(path, []byte(tc.data), 0o600); err != nil {
				t.Fatal(err)
			}
			pt, err := pricing.LoadPriceTable(path)
			if err == nil || !strings.Contains(err.Error(), tc.names) {
				t.Errorf("LoadPriceTable = %+v, %v; want an error naming %q", pt, err, tc.names)
			}
		})
	}
}

// TestLoadPriceTable_AcceptsTheDefault: the built-in table, written out as
// a starting point, loads as itself.
func TestLoadPriceTable_AcceptsTheDefault(t *testing.T) {
	want := pricing.DefaultUSEast1Prices()
	want.PerGBMonth["SNOW"] = 0
	data, err := json.MarshalIndent(want, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "prices.json")
	if err := os.WriteFile(path, append(data, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := pricing.LoadPriceTable(path)
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("loaded table (-want +got):\n%s", diff)
	}
}

func TestTierHasMinObjectSize(t *testing.T) {
	expectedTiers := []string{"STANDARD_IA_SMALL", "ONEZONE_IA_SMALL", "GLACIER_IR_SMALL"}
	for _, tier := range expectedTiers {
		if !pricing.TierHasMinObjectSize(tier) {
			t.Errorf("expected %s to have min object size", tier)
		}
	}

	for _, tier := range []string{"STANDARD", "STANDARD_IA", "INTELLIGENT_TIERING_FREQUENT_SMALL"} {
		if pricing.TierHasMinObjectSize(tier) {
			t.Errorf("%s should not have min object size", tier)
		}
	}
	if pricing.TierHasMinObjectSize("GLACIER") {
		t.Error("GLACIER should not have min object size penalty (only overhead)")
	}
}

func TestTierHasMonitoringCost(t *testing.T) {
	itTiers := []string{
		"INTELLIGENT_TIERING_FREQUENT",
		"INTELLIGENT_TIERING_INFREQUENT",
		"INTELLIGENT_TIERING_ARCHIVE_INSTANT",
		"INTELLIGENT_TIERING_ARCHIVE",
		"INTELLIGENT_TIERING_DEEP_ARCHIVE",
	}

	for _, tier := range itTiers {
		if !pricing.TierHasMonitoringCost(tier) {
			t.Errorf("expected %s to have monitoring cost", tier)
		}
	}

	if pricing.TierHasMonitoringCost("STANDARD") {
		t.Error("STANDARD should not have monitoring cost")
	}
}

func TestTierHasGlacierOverhead(t *testing.T) {
	glacierTiers := []string{
		"GLACIER",
		"DEEP_ARCHIVE",
		"INTELLIGENT_TIERING_ARCHIVE",
		"INTELLIGENT_TIERING_DEEP_ARCHIVE",
	}

	for _, tier := range glacierTiers {
		if !pricing.TierHasGlacierOverhead(tier) {
			t.Errorf("expected %s to have glacier overhead", tier)
		}
	}

	if pricing.TierHasGlacierOverhead("GLACIER_IR") {
		t.Error("GLACIER_IR should not have glacier overhead")
	}
}

// TestMonthlyTotalMatchesComputeMonthlyCost pins MonthlyTotalMicrodollars
// and Compiled.MonthlyTotal to ComputeMonthlyCost's total over random
// breakdowns of every tier, including tier IDs past the table, tiers a
// custom table leaves out, and small objects that pay the minimum-size
// penalty.
func TestMonthlyTotalMatchesComputeMonthlyCost(t *testing.T) {
	partial := pricing.DefaultUSEast1Prices()
	// Surcharge-bearing tiers: pricing them at 0 would still add
	// monitoring and the Standard-rate Glacier index overhead.
	for _, name := range []string{"GLACIER", "INTELLIGENT_TIERING_ARCHIVE", "INTELLIGENT_TIERING_FREQUENT", "STANDARD_IA"} {
		delete(partial.PerGBMonth, name)
	}
	tables := []struct {
		name string
		pt   pricing.PriceTable
	}{
		{"default", pricing.DefaultUSEast1Prices()},
		{"partial", partial},
	}
	all := tiers.AllTiers()
	for _, tc := range tables {
		t.Run(tc.name, func(t *testing.T) {
			compiled := pricing.Compile(tc.pt)
			r := rand.New(rand.NewPCG(1, 2))
			for i := range 2000 {
				var breakdown []format.TierBreakdown
				for _, tier := range all {
					if r.IntN(3) != 0 {
						continue
					}
					breakdown = append(breakdown, format.TierBreakdown{
						TierID:      tier.ID,
						TierName:    tier.Name,
						ObjectCount: r.Uint64N(1 << 20),
						Bytes:       r.Uint64N(1 << (10 + r.IntN(31))), // small averages hit the minimum-size penalty
					})
				}
				if i%7 == 0 {
					breakdown = append(breakdown, format.TierBreakdown{TierID: tiers.NumTiers, TierName: "UNPRICED", ObjectCount: 5, Bytes: 5 << 30})
				}
				want := pricing.ComputeMonthlyCost(breakdown, tc.pt).TotalMicrodollars
				if got := pricing.MonthlyTotalMicrodollars(breakdown, tc.pt); got != want {
					t.Fatalf("case %d %+v: MonthlyTotalMicrodollars = %d, ComputeMonthlyCost total = %d", i, breakdown, got, want)
				}
				if got := compiled.MonthlyTotal(breakdown); got != want {
					t.Fatalf("case %d %+v: Compiled.MonthlyTotal = %d, ComputeMonthlyCost total = %d", i, breakdown, got, want)
				}
			}
		})
	}
	pt := pricing.DefaultUSEast1Prices()
	compiled := pricing.Compile(pt)
	standard := []format.TierBreakdown{{TierID: tiers.Standard, TierName: "STANDARD", ObjectCount: 1, Bytes: 1 << 30}}
	if allocs := testing.AllocsPerRun(10, func() {
		pricing.MonthlyTotalMicrodollars(standard, pt)
	}); allocs != 0 {
		t.Errorf("MonthlyTotalMicrodollars: %v allocs, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(10, func() {
		compiled.MonthlyTotal(standard)
	}); allocs != 0 {
		t.Errorf("Compiled.MonthlyTotal: %v allocs, want 0", allocs)
	}
}
