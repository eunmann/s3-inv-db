package seeder

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/eunmann/s3-inv-db/internal/benchutil"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// Test-only re-exports of unexported sentinel errors so the external
// seeder_test package can assert against them via errors.Is.
var (
	ErrEmptyBucket    = errEmptyBucket
	ErrEmptySrcBucket = errEmptySrcBucket
	ErrPrefixNotSlash = errPrefixNotSlash
	ErrUnknownFormat  = errUnknownFormat
)

// MD5Hex exposes md5Hex for tests.
func MD5Hex(b []byte) string { return md5Hex(b) }

// RunStampUUID exposes runStampUUID for tests.
func RunStampUUID(stamp time.Time, index int) string { return runStampUUID(stamp, index) }

// TierToS3Columns exposes tierToS3Columns for tests.
func TierToS3Columns(m *tiers.Mapping, id tiers.ID) (S3InventoryColumns, error) {
	return tierToS3Columns(m, id)
}

// DataPayload re-exports the unexported dataPayload as a type alias
// so tests in the seeder_test package can read Body and Size by name.
type DataPayload = dataPayload

// EncodeCSVGz exposes encodeCSVGz for tests.
func EncodeCSVGz(srcBucket string, seed int64, objects []benchutil.FakeObject) (DataPayload, error) {
	return encodeCSVGz(srcBucket, seed, objects)
}

// EncodeVersionedCSVGz writes both versions of objects, in their class.
func EncodeVersionedCSVGz(srcBucket string, seed int64, objects []benchutil.FakeObject) (DataPayload, error) {
	return versionedCSVGzEncoder(nil)(srcBucket, seed, objects)
}

// EncodeOldInGlacierCSVGz writes both versions, the older in GLACIER.
func EncodeOldInGlacierCSVGz(srcBucket string, seed int64, objects []benchutil.FakeObject) (DataPayload, error) {
	return versionedCSVGzEncoder(&S3InventoryColumns{StorageClass: "GLACIER"})(srcBucket, seed, objects)
}

// EncodeVersionedParquet writes both versions of objects, in their class.
func EncodeVersionedParquet(srcBucket string, seed int64, objects []benchutil.FakeObject) (DataPayload, error) {
	return versionedParquetEncoder(nil)(srcBucket, seed, objects)
}

// EncodeOldInGlacierParquet writes both versions, the older in GLACIER.
func EncodeOldInGlacierParquet(srcBucket string, seed int64, objects []benchutil.FakeObject) (DataPayload, error) {
	return versionedParquetEncoder(&S3InventoryColumns{StorageClass: "GLACIER"})(srcBucket, seed, objects)
}

// EncodeParquet exposes encodeParquet for tests.
func EncodeParquet(srcBucket string, seed int64, objects []benchutil.FakeObject) (DataPayload, error) {
	return encodeParquet(srcBucket, seed, objects)
}

// NewS3ClientForTest exposes newS3Client for tests.
func NewS3ClientForTest(ctx context.Context) (*s3.Client, error) { return newS3Client(ctx) }

// GenerateInventory exposes generateInventory for tests.
func GenerateInventory(ctx context.Context, cfg Config, index int, seed int64) (InventoryInfo, error) {
	return generateInventory(ctx, cfg, index, seed)
}

// GetGeneratorConfig exposes getGeneratorConfig for tests.
func GetGeneratorConfig(preset string, numObjects int) benchutil.GeneratorConfig {
	return getGeneratorConfig(preset, numObjects)
}

// AutoChunkCount exposes autoChunkCount for tests.
func AutoChunkCount(objects int) int { return autoChunkCount(objects) }
