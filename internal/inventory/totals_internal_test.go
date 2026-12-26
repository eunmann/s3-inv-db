package inventory

import (
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// A stored class this version doesn't know keeps its bytes, unpriced,
// rather than failing the whole restore.
func TestDecodeTotals_UnknownClass(t *testing.T) {
	got, err := decodeTotals(`{"objects":1,"bytes":5,"tiers":[{"name":"NEW_CLASS","objects":1,"bytes":5}]}`)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Tiers) != 1 || got.Tiers[0].TierID != tiers.NumTiers || got.Tiers[0].Bytes != 5 {
		t.Errorf("tiers = %+v", got.Tiers)
	}
	if pricing.Compile(pricing.DefaultUSEast1Prices()).Priced(got.Tiers) {
		t.Error("an unknown class is priced")
	}
}
