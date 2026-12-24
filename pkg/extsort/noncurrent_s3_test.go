//go:build integration

package extsort_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/eunmann/s3-inv-db/internal/s3test"
	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/s3fetch"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	gocmp "github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/parquet-go/parquet-go"
)

// versionedRow is a row of an all-versions inventory.
type versionedRow struct {
	Bucket         string `parquet:"bucket"`
	Key            string `parquet:"key"`
	VersionID      string `parquet:"version_id"`
	IsLatest       bool   `parquet:"is_latest"`
	IsDeleteMarker bool   `parquet:"is_delete_marker"`
	Size           *int64 `parquet:"size,optional"`
	StorageClass   string `parquet:"storage_class"`
}

// randomVersions is objects with up to four versions each, now and then
// headed by a delete marker, which leaves every stored one noncurrent.
func randomVersions(rng *rand.Rand, objects int) []versionedRow {
	classes := []string{"STANDARD", "STANDARD_IA", "GLACIER", "DEEP_ARCHIVE"}
	var out []versionedRow
	for i := range objects {
		key := fmt.Sprintf("t%d/d%02d/o%05d", rng.IntN(4), rng.IntN(20), i)
		latest := true
		if rng.IntN(8) == 0 {
			out = append(out, versionedRow{Bucket: "src", Key: key, VersionID: "m", IsLatest: true, IsDeleteMarker: true})
			latest = false
		}
		for v := range 1 + rng.IntN(4) {
			size := rng.Int64N(1 << (10 + rng.UintN(20)))
			out = append(out, versionedRow{
				Bucket: "src", Key: key, VersionID: strconv.Itoa(v), IsLatest: latest, Size: &size,
				StorageClass: classes[rng.IntN(len(classes))],
			})
			latest = false
		}
	}
	rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })

	return out
}

// scanVersions is every prefix's breakdown by a direct scan of rows.
func scanVersions(t *testing.T, rows []versionedRow) map[string]map[tiers.ID]format.TierBreakdown {
	t.Helper()
	want := map[string]map[tiers.ID]format.TierBreakdown{}
	for _, r := range rows {
		if r.IsDeleteMarker {
			continue
		}
		id, err := tiers.FromS3(r.StorageClass, "")
		if err != nil {
			t.Fatal(err)
		}
		size := uint64(*r.Size)
		id = tiers.Resolve(id, size)
		for _, prefix := range ancestorPrefixes(r.Key) {
			if want[prefix] == nil {
				want[prefix] = map[tiers.ID]format.TierBreakdown{}
			}
			b := want[prefix][id]
			b.TierID, b.TierName = id, tiers.AllTiers()[id].Name
			b.ObjectCount++
			b.Bytes += size
			if !r.IsLatest {
				b.NoncurrentCount++
				b.NoncurrentBytes += size
			}
			want[prefix][id] = b
		}
	}

	return want
}

func uploadParquetVersions(t *testing.T, fc *s3fetch.Client, rows []versionedRow) string {
	t.Helper()
	bucket := s3test.Bucket(t, fc.Raw())
	put := func(key string, body []byte) {
		if _, err := fc.Raw().PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body),
		}); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}
	var buf bytes.Buffer
	if err := parquet.Write(&buf, rows); err != nil {
		t.Fatal(err)
	}
	manifest, err := json.Marshal(map[string]any{
		"sourceBucket": "src", "destinationBucket": "arn:aws:s3:::" + bucket, "version": "2016-11-30",
		"creationTimestamp": "1766534400000", "fileFormat": "Parquet", "fileSchema": awsParquetSchema,
		"files": []map[string]any{{"key": "inv/data/part-0.parquet", "size": buf.Len()}},
	})
	if err != nil {
		t.Fatal(err)
	}
	put("inv/data/part-0.parquet", buf.Bytes())
	put("inv/manifest.json", manifest)

	return "s3://" + bucket + "/inv/manifest.json"
}

// TestPipelineRun_NoncurrentVersions: from CSV and from Parquet, every
// prefix's classes, current and noncurrent, equal a direct scan of the
// inventory, and the index says what it covers.
func TestPipelineRun_NoncurrentVersions(t *testing.T) {
	rows := randomVersions(rand.New(rand.NewPCG(12, 24)), 4000)
	want := scanVersions(t, rows)
	csvRows := make([][]string, len(rows))
	for i, r := range rows {
		size := ""
		if r.Size != nil {
			size = strconv.FormatInt(*r.Size, 10)
		}
		csvRows[i] = []string{
			r.Bucket, r.Key, r.VersionID, strconv.FormatBool(r.IsLatest), strconv.FormatBool(r.IsDeleteMarker), size, r.StorageClass,
		}
	}
	fc := s3test.FetchClient(t)
	for name, manifest := range map[string]string{
		"csv":     uploadCSVInventory(t, fc, "Bucket, Key, VersionId, IsLatest, IsDeleteMarker, Size, StorageClass", csvRows),
		"parquet": uploadParquetVersions(t, fc, rows),
	} {
		t.Run(name, func(t *testing.T) {
			outDir := filepath.Join(t.TempDir(), "index")
			if _, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, outDir); err != nil {
				t.Fatalf("Run: %v", err)
			}
			idx, err := indexread.Open(outDir)
			if err != nil {
				t.Fatal(err)
			}
			defer idx.Close()
			wantSource := format.Source{
				Bucket: "src", ScannedAt: time.Date(2025, 12, 24, 0, 0, 0, 0, time.UTC),
				AllVersions: true, IsLatest: true, StorageClass: true,
			}
			if got, ok := idx.Source(); !ok || got != wantSource {
				t.Errorf("source = %+v, %v; want %+v", got, ok, wantSource)
			}
			if got := idx.Count(); got != uint64(len(want)) {
				t.Errorf("%d prefixes, want %d", got, len(want))
			}
			for prefix, classes := range want {
				pos, ok := idx.Lookup(prefix)
				if !ok {
					t.Fatalf("prefix %q missing", prefix)
				}
				var list []format.TierBreakdown
				var old indexread.Stats
				for id := range tiers.NumTiers {
					if b, ok := classes[id]; ok {
						list = append(list, b)
						old.ObjectCount += b.NoncurrentCount
						old.TotalBytes += b.NoncurrentBytes
					}
				}
				if diff := gocmp.Diff(list, idx.TierBreakdown(pos), cmpopts.EquateEmpty()); diff != "" {
					t.Fatalf("%q (-scan +index):\n%s", prefix, diff)
				}
				if got, ok := idx.Noncurrent(pos); !ok || got != old {
					t.Fatalf("%q: noncurrent %+v, %v; want %+v", prefix, got, ok, old)
				}
			}
		})
	}
}

// TestPipelineRun_VersionsWithoutIsLatest: an all-versions inventory
// without IsLatest is counted whole and says it can't tell which
// versions are noncurrent; one whose IsLatest is unreadable fails.
func TestPipelineRun_VersionsWithoutIsLatest(t *testing.T) {
	fc := s3test.FetchClient(t)
	outDir := filepath.Join(t.TempDir(), "index")
	manifest := uploadCSVInventory(t, fc, "Bucket, Key, VersionId, Size",
		[][]string{{"src", "a/x", "2", "10"}, {"src", "a/x", "1", "5"}})
	if _, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, outDir); err != nil {
		t.Fatalf("Run: %v", err)
	}
	idx, err := indexread.Open(outDir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	if s, ok := idx.Source(); !ok || !s.AllVersions || s.IsLatest || s.StorageClass {
		t.Errorf("source = %+v, %v", s, ok)
	}
	if s, ok := idx.Noncurrent(0); ok {
		t.Errorf("noncurrent = %+v, want unknown", s)
	}

	bad := uploadCSVInventory(t, fc, "Bucket, Key, VersionId, IsLatest, Size", [][]string{{"src", "a/x", "2", "maybe", "10"}})
	if _, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), bad, filepath.Join(t.TempDir(), "index")); err == nil {
		t.Error("built an inventory whose IsLatest is unreadable")
	}
}
