package inventory

import (
	"encoding/json"
	"fmt"
	"slices"

	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// RunTotals is what a run held when it was last loaded. It outlives the
// run's index, so an unloaded run keeps its place in the history. Costs
// are left out: they are priced when shown.
type RunTotals struct {
	indexread.Stats

	// Tiers is the storage classes; empty when they are unknown.
	Tiers []format.TierBreakdown
	// Noncurrent is the noncurrent versions among Stats, nil when the
	// inventory doesn't say which they are.
	Noncurrent *indexread.Stats
	// Source is what the totals cover, nil when the index didn't record it.
	Source *format.Source
}

// totalsOf reads idx's totals off its root.
func totalsOf(idx *indexread.Index) *RunTotals {
	t := &RunTotals{Stats: idx.Stats(0), Tiers: idx.TierBreakdown(0)}
	if old, ok := idx.Noncurrent(0); ok {
		t.Noncurrent = &old
	}
	if src, ok := idx.Source(); ok {
		t.Source = &src
	}

	return t
}

// storedTotals is RunTotals as the store keeps it, in JSON.
type storedTotals struct {
	Objects    uint64         `json:"objects"`
	Bytes      uint64         `json:"bytes"`
	Noncurrent *storedStats   `json:"noncurrent,omitempty"`
	Tiers      []storedTier   `json:"tiers,omitempty"`
	Source     *format.Source `json:"source,omitempty"`
}

type storedStats struct {
	Objects uint64 `json:"objects"`
	Bytes   uint64 `json:"bytes"`
}

// storedTier is a storage class, by name.
type storedTier struct {
	Name              string `json:"name"`
	Objects           uint64 `json:"objects"`
	Bytes             uint64 `json:"bytes"`
	NoncurrentObjects uint64 `json:"noncurrent_objects,omitempty"`
	NoncurrentBytes   uint64 `json:"noncurrent_bytes,omitempty"`
}

// encodeTotals is t as the store keeps it; "" for none.
func encodeTotals(t *RunTotals) (string, error) {
	if t == nil {
		return "", nil
	}
	s := storedTotals{Objects: t.ObjectCount, Bytes: t.TotalBytes, Source: t.Source}
	if t.Noncurrent != nil {
		s.Noncurrent = &storedStats{Objects: t.Noncurrent.ObjectCount, Bytes: t.Noncurrent.TotalBytes}
	}
	for _, b := range t.Tiers {
		s.Tiers = append(s.Tiers, storedTier{
			Name: b.TierName, Objects: b.ObjectCount, Bytes: b.Bytes,
			NoncurrentObjects: b.NoncurrentCount, NoncurrentBytes: b.NoncurrentBytes,
		})
	}
	data, err := json.Marshal(s)
	if err != nil {
		return "", fmt.Errorf("encode run totals: %w", err)
	}

	return string(data), nil
}

func decodeTotals(data string) (*RunTotals, error) {
	if data == "" {
		return nil, nil //nolint:nilnil // a run never loaded has no totals
	}
	var s storedTotals
	if err := json.Unmarshal([]byte(data), &s); err != nil {
		return nil, fmt.Errorf("decode run totals: %w", err)
	}
	t := &RunTotals{ObjectCount: s.Objects, TotalBytes: s.Bytes, Source: s.Source}
	if s.Noncurrent != nil {
		t.Noncurrent = &indexread.Stats{ObjectCount: s.Noncurrent.Objects, TotalBytes: s.Noncurrent.Bytes}
	}
	all := tiers.AllTiers()
	for _, b := range s.Tiers {
		// A class this version doesn't know has no price.
		id := tiers.NumTiers
		if i := slices.IndexFunc(all, func(info tiers.Info) bool { return info.Name == b.Name }); i >= 0 {
			id = all[i].ID
		}
		t.Tiers = append(t.Tiers, format.TierBreakdown{
			TierID: id, TierName: b.Name, ObjectCount: b.Objects, Bytes: b.Bytes,
			NoncurrentCount: b.NoncurrentObjects, NoncurrentBytes: b.NoncurrentBytes,
		})
	}

	return t, nil
}
