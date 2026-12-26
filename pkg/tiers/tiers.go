// Package tiers defines S3 storage class and Intelligent-Tiering tier mappings.
package tiers

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// ErrUnknownTierID is returned when a caller looks up a tier id that
// is outside the valid range.
var ErrUnknownTierID = errors.New("unknown tier id")

// ID represents a logical tier identifier.
type ID uint8

// Tier IDs for all S3 storage classes and Intelligent-Tiering access tiers.
const (
	Standard ID = iota
	StandardIA
	OneZoneIA
	GlacierIR
	GlacierFR
	DeepArchive
	ReducedRedundancy
	ITFrequent
	ITInfrequent
	ITArchiveInstant
	ITArchive
	ITDeepArchive
	ITFrequentSmall // IT objects < 128 KiB: Frequent rate, no monitoring fee
	ExpressOneZone
	Outposts
	Snow
	StandardIASmall // the small tiers: objects < 128 KiB, billed as 128 KiB
	OneZoneIASmall
	GlacierIRSmall
	NumTiers // Sentinel value for array sizing
)

// NumSlots is the IDs a build and an index tell apart: each storage
// class's current objects, then each one's noncurrent versions.
const NumSlots = 2 * NumTiers

// Noncurrent returns the ID of class id's noncurrent versions, which
// only tier slots use: a TierBreakdown is by class.
func Noncurrent(id ID) ID { return id + NumTiers }

// IsNoncurrent reports whether id is a class's noncurrent versions.
func (id ID) IsNoncurrent() bool { return id >= NumTiers }

// Class returns the storage class of id, current or noncurrent.
func (id ID) Class() ID { return id % NumTiers }

// Name returns the class's name, as pricing and the API spell it;
// "UNKNOWN" for an ID that is no class.
func (id ID) Name() string {
	if int(id) >= len(allTiers) {
		return "UNKNOWN"
	}

	return allTiers[id].Name
}

// ClassStats is what a prefix holds in one storage class. Old and
// OldBytes are the noncurrent versions' part of Count and Bytes.
type ClassStats struct {
	Count, Bytes  uint64
	Old, OldBytes uint64
	Class         ID
}

// Add adds o's counts and bytes.
func (c *ClassStats) Add(o *ClassStats) {
	c.Count += o.Count
	c.Bytes += o.Bytes
	c.Old += o.Old
	c.OldBytes += o.OldBytes
}

// SmallObjectThresholdBytes is the size below which AWS bills an object
// differently: Intelligent-Tiering neither monitors nor moves it, and
// STANDARD_IA, ONEZONE_IA and GLACIER_IR bill it as this size.
// Source: https://aws.amazon.com/s3/pricing/
const SmallObjectThresholdBytes uint64 = 128 * 1024

// deepArchive is both an S3 storage class and an Intelligent-Tiering
// access tier.
const deepArchive = "DEEP_ARCHIVE"

// Info describes a storage tier.
type Info struct {
	Name       string `json:"name"`
	FilePrefix string `json:"file"`
	ID         ID     `json:"id"`
	// Noncurrent: the slot holds the class's noncurrent versions.
	Noncurrent bool `json:"noncurrent,omitempty"`
}

// allTiers is the canonical tier-ID-ordered list. Kept private so
// callers can only see it via AllTiers, which returns a defensive
// copy — preserves immutability without the per-call slice alloc that
// the previous "return literal" form caused.
//
//nolint:gochecknoglobals // immutable tier table by design
var allTiers = []Info{
	{ID: Standard, Name: "STANDARD", FilePrefix: "standard"},
	{ID: StandardIA, Name: "STANDARD_IA", FilePrefix: "standard_ia"},
	{ID: OneZoneIA, Name: "ONEZONE_IA", FilePrefix: "onezone_ia"},
	{ID: GlacierIR, Name: "GLACIER_IR", FilePrefix: "glacier_ir"},
	{ID: GlacierFR, Name: "GLACIER", FilePrefix: "glacier_fr"},
	{ID: DeepArchive, Name: deepArchive, FilePrefix: "deep_archive"},
	{ID: ReducedRedundancy, Name: "REDUCED_REDUNDANCY", FilePrefix: "reduced_redundancy"},
	{ID: ITFrequent, Name: "INTELLIGENT_TIERING_FREQUENT", FilePrefix: "it_frequent"},
	{ID: ITInfrequent, Name: "INTELLIGENT_TIERING_INFREQUENT", FilePrefix: "it_infrequent"},
	{ID: ITArchiveInstant, Name: "INTELLIGENT_TIERING_ARCHIVE_INSTANT", FilePrefix: "it_archive_instant"},
	{ID: ITArchive, Name: "INTELLIGENT_TIERING_ARCHIVE", FilePrefix: "it_archive"},
	{ID: ITDeepArchive, Name: "INTELLIGENT_TIERING_DEEP_ARCHIVE", FilePrefix: "it_deep_archive"},
	{ID: ITFrequentSmall, Name: "INTELLIGENT_TIERING_FREQUENT_SMALL", FilePrefix: "it_frequent_small"},
	{ID: ExpressOneZone, Name: "EXPRESS_ONEZONE", FilePrefix: "express_onezone"},
	{ID: Outposts, Name: "OUTPOSTS", FilePrefix: "outposts"},
	{ID: Snow, Name: "SNOW", FilePrefix: "snow"},
	{ID: StandardIASmall, Name: "STANDARD_IA_SMALL", FilePrefix: "standard_ia_small"},
	{ID: OneZoneIASmall, Name: "ONEZONE_IA_SMALL", FilePrefix: "onezone_ia_small"},
	{ID: GlacierIRSmall, Name: "GLACIER_IR_SMALL", FilePrefix: "glacier_ir_small"},
}

// AllTiers returns information about all supported tiers in tier-ID
// order. Returns a defensive copy so callers can't mutate the
// canonical table.
func AllTiers() []Info {
	return slices.Clone(allTiers)
}

// AllTierIDs returns every tier ID in ascending order. Used as the
// dense default when a builder records all tiers rather than a known
// present subset.
func AllTierIDs() []ID {
	ids := make([]ID, NumTiers)
	for i := range ids {
		ids[i] = ID(i)
	}

	return ids
}

// ErrUnknownStorageClass is returned by FromS3 for a storage class
// outside the values AWS documents for S3 Inventory.
var ErrUnknownStorageClass = errors.New("unknown storage class")

// ErrUnknownAccessTier is returned by FromS3 for an Intelligent-Tiering
// access tier outside the values AWS documents for S3 Inventory.
var ErrUnknownAccessTier = errors.New("unknown Intelligent-Tiering access tier")

// Mapping provides tier metadata by ID.
type Mapping struct {
	Tiers []Info
}

// NewMapping creates a new tier mapping with all supported tiers.
func NewMapping() *Mapping {
	return &Mapping{Tiers: AllTiers()}
}

// FromS3 maps an S3 Inventory StorageClass and
// IntelligentTieringAccessTier to a tier ID, in any letter case and with
// surrounding whitespace. An empty storage class is STANDARD, and
// INTELLIGENT_TIERING with an empty access tier is FREQUENT; an
// inventory without a StorageClass column gets no tier data at all. Any
// other value AWS does not document returns ErrUnknownStorageClass or
// ErrUnknownAccessTier: counting it under another tier would make the
// per-tier stats wrong.
func FromS3(storageClass, accessTier string) (ID, error) {
	if id, ok := canonicalID(storageClass, accessTier); ok {
		return id, nil
	}

	return fromS3Normalized(storageClass, accessTier)
}

// canonicalID classifies the exact spellings S3 Inventory writes, which
// is nearly every row, without trimming, upper-casing or a map lookup.
// Anything else misses and goes to fromS3Normalized.
func canonicalID(storageClass, accessTier string) (ID, bool) {
	switch storageClass {
	case "STANDARD", "":
		return Standard, true
	case "STANDARD_IA":
		return StandardIA, true
	case "ONEZONE_IA":
		return OneZoneIA, true
	case "GLACIER_IR":
		return GlacierIR, true
	case "GLACIER":
		return GlacierFR, true
	case deepArchive:
		return DeepArchive, true
	case "REDUCED_REDUNDANCY":
		return ReducedRedundancy, true
	case "EXPRESS_ONEZONE":
		return ExpressOneZone, true
	case "OUTPOSTS":
		return Outposts, true
	case "SNOW":
		return Snow, true
	case intelligentTiering:
		switch accessTier {
		case "", "FREQUENT_ACCESS", "FREQUENT":
			return ITFrequent, true
		case "INFREQUENT_ACCESS", "INFREQUENT":
			return ITInfrequent, true
		case "ARCHIVE_INSTANT_ACCESS":
			return ITArchiveInstant, true
		case "ARCHIVE_ACCESS", "ARCHIVE":
			return ITArchive, true
		case "DEEP_ARCHIVE_ACCESS", deepArchive:
			return ITDeepArchive, true
		}
	}

	return 0, false
}

// intelligentTiering is the storage class whose objects the access tier
// classifies.
const intelligentTiering = "INTELLIGENT_TIERING"

// maxS3NameLen is more than the longest storage class or access tier
// canonicalID knows, and at most the 32 bytes Go converts a
// non-escaping []byte to a string in without allocating.
const maxS3NameLen = 32

// fromS3Normalized is FromS3 for any spelling: it trims and upper-cases
// both fields into stack buffers, so a known value does not allocate.
func fromS3Normalized(storageClass, accessTier string) (ID, error) {
	var scBuf, atBuf [maxS3NameLen]byte
	sc, ok := normalizeS3Name(&scBuf, storageClass)
	if !ok {
		return 0, fmt.Errorf("%w %q", ErrUnknownStorageClass, storageClass)
	}
	if string(sc) != intelligentTiering {
		if id, ok := canonicalID(string(sc), ""); ok {
			return id, nil
		}

		return 0, fmt.Errorf("%w %q", ErrUnknownStorageClass, storageClass)
	}
	if at, ok := normalizeS3Name(&atBuf, accessTier); ok {
		if id, ok := canonicalID(intelligentTiering, string(at)); ok {
			return id, nil
		}
	}

	return 0, fmt.Errorf("%w %q", ErrUnknownAccessTier, accessTier)
}

// normalizeS3Name writes s, trimmed and with ASCII letters upper-cased,
// into buf. False when it does not fit, so is no known value.
func normalizeS3Name(buf *[maxS3NameLen]byte, s string) ([]byte, bool) {
	s = strings.TrimSpace(s)
	if len(s) > len(buf) {
		return nil, false
	}
	out := buf[:len(s)]
	for i := range len(s) {
		c := s[i]
		if 'a' <= c && c <= 'z' {
			c -= 'a' - 'A'
		}
		out[i] = c
	}

	return out, true
}

// Resolve adjusts a classification by object size: below 128 KiB, a tier
// that bills small objects differently becomes its small tier.
func Resolve(id ID, size uint64) ID {
	if size >= SmallObjectThresholdBytes {
		return id
	}
	switch id {
	case ITFrequent:
		return ITFrequentSmall
	case StandardIA:
		return StandardIASmall
	case OneZoneIA:
		return OneZoneIASmall
	case GlacierIR:
		return GlacierIRSmall
	default:
		return id
	}
}

// SmallParent returns the tier whose small objects id holds, and false
// when id is not a small tier.
func SmallParent(id ID) (ID, bool) {
	switch id {
	case ITFrequentSmall:
		return ITFrequent, true
	case StandardIASmall:
		return StandardIA, true
	case OneZoneIASmall:
		return OneZoneIA, true
	case GlacierIRSmall:
		return GlacierIR, true
	default:
		return id, false
	}
}

// ByID returns tier info by ID. The bool is false when id is out of range.
func (m *Mapping) ByID(id ID) (Info, bool) {
	if int(id) < len(m.Tiers) {
		return m.Tiers[id], true
	}

	return Info{}, false
}

// ManifestFile is the tier manifest's name in the index directory.
const ManifestFile = "tiers.json"

// Manifest is written to tiers.json in the index directory.
type Manifest struct {
	Tiers []Info `json:"tiers"`
	// ClassesUnknown: the inventory has no StorageClass column, so the
	// slots tell only current objects from noncurrent versions.
	ClassesUnknown bool `json:"classes_unknown,omitempty"`
}

// EncodeManifest returns the contents of tiers.json listing the slots
// that have data.
func EncodeManifest(present []ID, classesUnknown bool) ([]byte, error) {
	mapping := NewMapping()
	manifest := Manifest{
		Tiers:          make([]Info, 0, len(present)),
		ClassesUnknown: classesUnknown,
	}
	for _, id := range present {
		info, ok := mapping.ByID(id.Class())
		if !ok || id >= NumSlots {
			return nil, fmt.Errorf("%w: %d", ErrUnknownTierID, id)
		}
		info.Noncurrent = id.IsNoncurrent()
		manifest.Tiers = append(manifest.Tiers, info)
	}

	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal tier manifest: %w", err)
	}

	return data, nil
}

// ReadManifest reads tiers.json from the index directory. Returns an
// empty Manifest (zero Tiers) when the file is missing so callers
// can dispatch on len(manifest.Tiers) rather than nil-checking.
func ReadManifest(dir string) (*Manifest, error) {
	path := filepath.Join(dir, ManifestFile)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return &Manifest{}, nil
		}

		return nil, fmt.Errorf("read tier manifest: %w", err)
	}

	var manifest Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("parse tier manifest: %w", err)
	}

	return &manifest, nil
}
