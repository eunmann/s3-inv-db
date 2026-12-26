//go:build integration

package extsort_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/eunmann/s3-inv-db/internal/s3test"
	"github.com/eunmann/s3-inv-db/internal/seeder"
	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/s3fetch"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/rs/zerolog"
)

type seeded struct {
	client   *s3fetch.Client
	manifest string // s3:// URI
}

// seedManifest uploads a small synthetic inventory.
func seedManifest(t *testing.T) seeded {
	t.Helper()
	fc := s3test.FetchClient(t)
	bucket := s3test.Bucket(t, fc.Raw())
	info, err := seeder.UploadInventory(t.Context(), fc.Raw(), seeder.Config{
		Target:  seeder.TargetS3,
		Objects: 500,
		Preset:  "small",
		Seed:    7,
		Logger:  zerolog.Nop(),
	}, seeder.S3Config{Bucket: bucket, Prefix: "inv/", SrcBucket: "src"}, 1, 7, time.Now().UTC().Truncate(time.Minute))
	if err != nil {
		t.Fatalf("UploadInventory: %v", err)
	}

	return seeded{client: fc, manifest: info.Path}
}

func TestPipelineRun_ReplacesPreviousIndex(t *testing.T) {
	s := seedManifest(t)
	fc, manifest := s.client, s.manifest
	outDir := filepath.Join(t.TempDir(), "index")

	for range 2 {
		if _, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, outDir); err != nil {
			t.Fatalf("Run: %v", err)
		}
	}
	idx, err := indexread.Open(outDir)
	if err != nil {
		t.Fatalf("open rebuilt index: %v", err)
	}
	defer idx.Close()
	if idx.Count() == 0 {
		t.Error("rebuilt index is empty")
	}
	entries, err := os.ReadDir(filepath.Dir(outDir))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("staging or replaced directories left behind: %v", entries)
	}
}

func TestPipelineRun_FailedFinalSpillFailsTheBuild(t *testing.T) {
	s := seedManifest(t)
	fc, manifest := s.client, s.manifest
	outDir := filepath.Join(t.TempDir(), "index")
	// A small inventory spills only once, at the end of each worker. A
	// temp "dir" that is a regular file makes that spill fail for any
	// user, root included.
	notADir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notADir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := extsort.DefaultConfig()
	cfg.TempDir = notADir

	if _, err := extsort.NewPipeline(cfg, fc).Run(t.Context(), manifest, outDir); err == nil {
		t.Fatal("Run succeeded although every run file failed to write")
	}
	if _, err := os.Stat(outDir); !os.IsNotExist(err) {
		t.Errorf("failed build left something at outDir: %v", err)
	}
}

func TestPipelineRun_FailureKeepsPreviousIndex(t *testing.T) {
	s := seedManifest(t)
	fc, manifest := s.client, s.manifest
	outDir := filepath.Join(t.TempDir(), "index")
	if _, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, outDir); err != nil {
		t.Fatalf("first Run: %v", err)
	}
	before, err := os.ReadFile(filepath.Join(outDir, format.ManifestFile))
	if err != nil {
		t.Fatal(err)
	}

	missing := manifest[:len(manifest)-len("manifest.json")] + "missing.json"
	if _, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), missing, outDir); err == nil {
		t.Fatal("Run succeeded with a missing manifest")
	}

	after, err := os.ReadFile(filepath.Join(outDir, format.ManifestFile))
	if err != nil {
		t.Fatalf("previous index damaged by a failed build: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Error("previous index changed by a failed build")
	}
	entries, err := os.ReadDir(filepath.Dir(outDir))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("staging directory left behind: %v", entries)
	}
}

// uploadCSVInventory writes a one-file gzipped CSV inventory with the
// given schema and rows and returns its manifest URI.
func uploadCSVInventory(t *testing.T, fc *s3fetch.Client, schema string, rows [][]string) string {
	t.Helper()

	return uploadCSVChunk(t, fc, "inv/data/part-0.csv.gz", true, schema, rows)
}

// uploadCSVChunk writes a one-file CSV inventory whose file is chunkKey,
// gzipped or not, and returns its manifest URI.
func uploadCSVChunk(t *testing.T, fc *s3fetch.Client, chunkKey string, gzipped bool, schema string, rows [][]string) string {
	t.Helper()

	return uploadCSVFiles(t, fc, gzipped, schema, []csvFile{{key: chunkKey, rows: rows}})
}

// csvFile is one file of a CSV inventory.
type csvFile struct {
	key  string
	rows [][]string
}

// uploadCSVFiles writes a CSV inventory of files, gzipped or not, and
// returns its manifest URI.
func uploadCSVFiles(t *testing.T, fc *s3fetch.Client, gzipped bool, schema string, files []csvFile) string {
	t.Helper()
	bucket := s3test.Bucket(t, fc.Raw())
	put := func(key string, body []byte) {
		if _, err := fc.Raw().PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body),
		}); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}
	listed := make([]map[string]any, 0, len(files))
	for _, f := range files {
		var buf bytes.Buffer
		var out io.Writer = &buf
		gz := gzip.NewWriter(&buf)
		if gzipped {
			out = gz
		}
		w := csv.NewWriter(out)
		if err := w.WriteAll(f.rows); err != nil {
			t.Fatal(err)
		}
		if gzipped {
			if err := gz.Close(); err != nil {
				t.Fatal(err)
			}
		}
		put(f.key, buf.Bytes())
		listed = append(listed, map[string]any{"key": f.key, "size": buf.Len()})
	}
	manifest, err := json.Marshal(map[string]any{
		"sourceBucket":      "src",
		"destinationBucket": "arn:aws:s3:::" + bucket,
		"version":           "2016-11-30",
		"creationTimestamp": "1766534400000",
		"fileFormat":        "CSV",
		"fileSchema":        schema,
		"files":             listed,
	})
	if err != nil {
		t.Fatal(err)
	}
	put("inv/manifest.json", manifest)

	return "s3://" + bucket + "/inv/manifest.json"
}

// An all-versions CSV inventory: keys are URL-encoded, delete markers
// have no size and are not objects, noncurrent versions are stored bytes.
func TestPipelineRun_CSVEncodedKeysAndVersions(t *testing.T) {
	fc := s3test.FetchClient(t)
	manifest := uploadCSVInventory(t, fc,
		"Bucket, Key, VersionId, IsLatest, IsDeleteMarker, Size, StorageClass",
		[][]string{
			{"src", "my+folder/a%2Bb.txt", "v2", "true", "false", "100", "STANDARD"},
			{"src", "my+folder/a%2Bb.txt", "v1", "false", "false", "40", "STANDARD"},
			{"src", "my+folder/gone.txt", "v3", "true", "true", "", ""},
			{"src", "donn%C3%A9es/x.csv", "v1", "true", "false", "7", "GLACIER"},
		})
	outDir := filepath.Join(t.TempDir(), "index")
	if _, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, outDir); err != nil {
		t.Fatalf("Run: %v", err)
	}
	idx, err := indexread.Open(outDir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()

	cases := []struct {
		prefix         string
		objects, bytes uint64
	}{
		{"my folder/", 2, 140}, // two stored versions; the delete marker is not counted
		{"données/", 1, 7},
		{"", 3, 147},
	}
	for _, c := range cases {
		st, ok := idx.StatsForPrefix(c.prefix)
		if !ok {
			t.Errorf("prefix %q missing", c.prefix)

			continue
		}
		if st.ObjectCount != c.objects || st.TotalBytes != c.bytes {
			t.Errorf("prefix %q = %d objects / %d bytes, want %d / %d", c.prefix, st.ObjectCount, st.TotalBytes, c.objects, c.bytes)
		}
	}
	if _, ok := idx.StatsForPrefix("my+folder/"); ok {
		t.Error("undecoded prefix my+folder/ present in the index")
	}
}

// A CSV chunk many times the reader's 64 KiB line buffer, whose rows
// switch storage class / access tier every few rows, gets per-tier stats
// equal to a direct count. Every line has the same length and its storage
// class at the same offset, and GLACIER_IR and ONEZONE_IA are the same
// length, so a tier cache that kept a view of the buffer after a refill
// would read another row's class and match the wrong pair.
func TestPipelineRun_CSVTierStatsAcrossBufferRefills(t *testing.T) {
	const (
		rows     = 60_000
		prefixes = 7
		lineLen  = 96
	)
	type pair struct{ class, access string }
	pairs := []pair{
		{"GLACIER_IR", ""},
		{"ONEZONE_IA", ""},
		{"GLACIER_IR", ""},
		{"ONEZONE_IA", ""},
		{"STANDARD", ""},
		{"GLACIER", ""},
		{"INTELLIGENT_TIERING", "FREQUENT"},
		{"INTELLIGENT_TIERING", "INFREQUENT"},
		{"INTELLIGENT_TIERING", "ARCHIVE_INSTANT_ACCESS"},
	}
	type tierKey struct {
		prefix string
		tier   tiers.ID
	}
	want := map[tierKey]format.TierBreakdown{}
	rng := rand.New(rand.NewPCG(1, 2))
	records := make([][]string, 0, rows)
	var p pair
	for i := range rows {
		if i == 0 || rng.IntN(3) == 0 {
			p = pairs[rng.IntN(len(pairs))]
		}
		size := rng.Uint64N(2 * tiers.SmallObjectThresholdBytes)
		dir := fmt.Sprintf("d%d/", i%prefixes)
		head := fmt.Sprintf("src,%s,%s,%010d,", p.class, p.access, size)
		key := dir + fmt.Sprintf("k%06d-", i)
		key += strings.Repeat("x", lineLen-1-len(head)-len(key))
		records = append(records, []string{"src", p.class, p.access, fmt.Sprintf("%010d", size), key})

		id, err := tiers.FromS3(p.class, p.access)
		if err != nil {
			t.Fatal(err)
		}
		tier := tiers.Resolve(id, size)
		for _, prefix := range []string{"", dir} {
			tb := want[tierKey{prefix, tier}]
			tb.ObjectCount++
			tb.Bytes += size
			want[tierKey{prefix, tier}] = tb
		}
	}
	fc := s3test.FetchClient(t)
	manifest := uploadCSVInventory(t, fc, "Bucket, StorageClass, IntelligentTieringAccessTier, Size, Key", records)
	outDir := filepath.Join(t.TempDir(), "index")
	if _, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, outDir); err != nil {
		t.Fatalf("Run: %v", err)
	}
	idx, err := indexread.Open(outDir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()

	got := map[tierKey]format.TierBreakdown{}
	for i := range prefixes {
		for _, prefix := range []string{"", fmt.Sprintf("d%d/", i)} {
			pos, ok := idx.Lookup(prefix)
			if !ok {
				t.Fatalf("prefix %q missing", prefix)
			}
			for _, tb := range idx.TierBreakdown(pos) {
				got[tierKey{prefix, tb.TierID}] = format.TierBreakdown{ObjectCount: tb.ObjectCount, Bytes: tb.Bytes}
			}
		}
	}
	for k, w := range want {
		if g := got[k]; g != w {
			t.Errorf("prefix %q tier %d = %d objects / %d bytes, want %d / %d", k.prefix, k.tier, g.ObjectCount, g.Bytes, w.ObjectCount, w.Bytes)
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("prefix %q has unexpected tier %d", k.prefix, k.tier)
		}
	}
}

// EXPRESS_ONEZONE, OUTPOSTS and SNOW rows are counted under their own
// tiers, not STANDARD; a row with no storage class is STANDARD.
func TestPipelineRun_CSVNewStorageClassTiers(t *testing.T) {
	fc := s3test.FetchClient(t)
	manifest := uploadCSVInventory(t, fc, "Bucket, Key, Size, StorageClass",
		[][]string{
			{"src", "a/std.txt", "1", "STANDARD"},
			{"src", "a/blank.txt", "2", ""},
			{"src", "a/express.txt", "10", "EXPRESS_ONEZONE"},
			{"src", "a/outposts.txt", "100", "OUTPOSTS"},
			{"src", "a/snow.txt", "1000", "SNOW"},
			{"src", "a/snow2.txt", "2000", "snow"},
		})
	outDir := filepath.Join(t.TempDir(), "index")
	if _, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, outDir); err != nil {
		t.Fatalf("Run: %v", err)
	}
	idx, err := indexread.Open(outDir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	pos, ok := idx.Lookup("a/")
	if !ok {
		t.Fatal("prefix a/ missing")
	}
	want := []format.TierBreakdown{
		{TierID: tiers.Standard, TierName: "STANDARD", ObjectCount: 2, Bytes: 3},
		{TierID: tiers.ExpressOneZone, TierName: "EXPRESS_ONEZONE", ObjectCount: 1, Bytes: 10},
		{TierID: tiers.Outposts, TierName: "OUTPOSTS", ObjectCount: 1, Bytes: 100},
		{TierID: tiers.Snow, TierName: "SNOW", ObjectCount: 2, Bytes: 3000},
	}
	if got := idx.TierBreakdown(pos); !slices.Equal(got, want) {
		t.Errorf("a/ tiers = %+v, want %+v", got, want)
	}
}

// Storage classes are known by the inventory's schema: a missing column
// leaves the index without tier data, an empty value is STANDARD. Totals
// are exact either way.
func TestPipelineRun_CSVWithoutStorageClassColumn(t *testing.T) {
	fc := s3test.FetchClient(t)
	for _, tt := range []struct {
		schema  string
		rows    [][]string
		classes bool
	}{
		{"Bucket, Key, Size", [][]string{{"src", "a/x", "1"}, {"src", "a/b/y", "2"}}, false},
		{"Bucket, Key, Size, StorageClass", [][]string{{"src", "a/x", "1", ""}, {"src", "a/b/y", "2", ""}}, true},
	} {
		outDir := filepath.Join(t.TempDir(), "index")
		if _, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), uploadCSVInventory(t, fc, tt.schema, tt.rows), outDir); err != nil {
			t.Fatalf("%s: Run: %v", tt.schema, err)
		}
		idx, err := indexread.Open(outDir)
		if err != nil {
			t.Fatal(err)
		}
		if idx.HasTierData() != tt.classes || idx.NoStorageClass() == tt.classes {
			t.Errorf("%s: tier data %v, no storage class %v", tt.schema, idx.HasTierData(), idx.NoStorageClass())
		}
		if st, ok := idx.StatsForPrefix("a/"); !ok || st.ObjectCount != 2 || st.TotalBytes != 3 {
			t.Errorf("%s: a/ = %+v, want 2 objects and 3 bytes", tt.schema, st)
		}
		if err := idx.Close(); err != nil {
			t.Error(err)
		}
	}
}

// A storage class or Intelligent-Tiering access tier AWS does not
// document fails the build with an error naming the value, the file and
// the object, and leaves no index; an empty storage class is STANDARD.
func TestPipelineRun_FailsOnUnknownStorageClass(t *testing.T) {
	const chunk = "inv/data/part-0.csv.gz"
	for _, c := range []struct {
		name, class, access string
		want                error
		value               string
	}{
		{"storage class", "GLACIER_DEEP", "", tiers.ErrUnknownStorageClass, `"GLACIER_DEEP"`},
		{"access tier", "INTELLIGENT_TIERING", "COLD_ACCESS", tiers.ErrUnknownAccessTier, `"COLD_ACCESS"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			fc := s3test.FetchClient(t)
			manifest := uploadCSVInventory(t, fc, "Bucket, Key, Size, StorageClass, IntelligentTieringAccessTier",
				[][]string{
					{"src", "a/blank.txt", "5", "", ""},
					{"src", "a/odd.txt", "7", c.class, c.access},
				})
			outDir := filepath.Join(t.TempDir(), "index")
			_, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, outDir)
			if !errors.Is(err, c.want) {
				t.Fatalf("Run error = %v, want %v", err, c.want)
			}
			for _, part := range []string{c.value, chunk, `"a/odd.txt"`} {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("Run error %q does not name %s", err, part)
				}
			}
			if _, statErr := os.Stat(outDir); !os.IsNotExist(statErr) {
				t.Errorf("failed build left something at outDir: %v", statErr)
			}
		})
	}
}

// A CSV chunk is gunzipped when its content is gzip, whatever its key
// says: reading gzip as text would fail every row as an anomaly, or with
// AllowAnomalies index garbage.
func TestPipelineRun_CSVGzipDetectedByContent(t *testing.T) {
	for _, c := range []struct {
		key     string
		gzipped bool
	}{
		{"inv/data/part-0.csv", true},
		{"inv/data/part-0.csv.gz", false},
		{"inv/data/part-0.csv", false},
	} {
		t.Run(fmt.Sprintf("%s/gzipped=%v", c.key, c.gzipped), func(t *testing.T) {
			fc := s3test.FetchClient(t)
			manifest := uploadCSVChunk(t, fc, c.key, c.gzipped, "Bucket, Key, Size",
				[][]string{{"src", "a/x.txt", "100"}, {"src", "a/b/y.txt", "23"}})
			outDir := filepath.Join(t.TempDir(), "index")
			if _, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, outDir); err != nil {
				t.Fatalf("Run: %v", err)
			}
			idx, err := indexread.Open(outDir)
			if err != nil {
				t.Fatal(err)
			}
			defer idx.Close()
			if st, ok := idx.StatsForPrefix("a/"); !ok || st.ObjectCount != 2 || st.TotalBytes != 123 {
				t.Errorf("a/ = %+v, %v; want 2 objects, 123 bytes", st, ok)
			}
		})
	}
}

// A CSV row cut off before its storage class fails the build: read as
// STANDARD it would put its bytes in the wrong class.
func TestPipelineRun_FailsOnCutOffRow(t *testing.T) {
	fc := s3test.FetchClient(t)
	manifest := uploadCSVInventory(t, fc, "Bucket, Key, Size, StorageClass",
		[][]string{
			{"src", "a/ok.txt", "100", "GLACIER"},
			{"src", "a/cut.txt", "100"},
		})

	_, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, filepath.Join(t.TempDir(), "index"))
	if !errors.Is(err, extsort.ErrInventoryAnomalies) || !strings.Contains(err.Error(), "1 rows with a wrong column count") {
		t.Fatalf("Run error = %v, want ErrInventoryAnomalies counting the row", err)
	}
}

// A key longer than S3 allows fails the build; the longest does not.
func TestPipelineRun_FailsOnTooLongKey(t *testing.T) {
	fc := s3test.FetchClient(t)
	for length, fails := range map[int]bool{1024: false, 1025: true} {
		manifest := uploadCSVInventory(t, fc, "Bucket, Key, Size, StorageClass",
			[][]string{{"src", strings.Repeat("d/", 500) + strings.Repeat("k", length-1000), "1", "STANDARD"}})
		_, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, filepath.Join(t.TempDir(), "index"))
		if fails != errors.Is(err, extsort.ErrKeyTooLong) || !fails && err != nil {
			t.Errorf("a %d-byte key: err = %v", length, err)
		}
	}
}

// A row that can't be read exactly fails the build (exact answers):
// here a size that doesn't parse. AllowAnomalies accepts it, indexed as 0.
func TestPipelineRun_FailsOnAnomalousRows(t *testing.T) {
	fc := s3test.FetchClient(t)
	manifest := uploadCSVInventory(t, fc, "Bucket, Key, Size",
		[][]string{
			{"src", "a/ok.txt", "100"},
			{"src", "a/bad.txt", "12x"},
		})

	_, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, filepath.Join(t.TempDir(), "index"))
	if !errors.Is(err, extsort.ErrInventoryAnomalies) {
		t.Fatalf("Run error = %v, want ErrInventoryAnomalies", err)
	}

	cfg := extsort.DefaultConfig()
	cfg.AllowAnomalies = true
	outDir := filepath.Join(t.TempDir(), "index")
	if _, err := extsort.NewPipeline(cfg, fc).Run(t.Context(), manifest, outDir); err != nil {
		t.Fatalf("Run with AllowAnomalies: %v", err)
	}
	idx, err := indexread.Open(outDir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	if st, ok := idx.StatsForPrefix("a/"); !ok || st.ObjectCount != 2 || st.TotalBytes != 100 {
		t.Errorf("a/ = %+v, %v; want 2 objects, 100 bytes", st, ok)
	}
}

// A downloaded chunk whose size differs from its manifest entry (a
// truncated or replaced file) fails the build.
func TestPipelineRun_FailsOnChunkSizeMismatch(t *testing.T) {
	fc := s3test.FetchClient(t)
	manifest := uploadCSVInventory(t, fc, "Bucket, Key, Size", [][]string{{"src", "a/ok.txt", "100"}})
	bucket, key := splitS3URI(t, manifest)
	out, err := fc.Raw().GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.NewDecoder(out.Body).Decode(&m); err != nil {
		t.Fatal(err)
	}
	_ = out.Body.Close()
	file := m["files"].([]any)[0].(map[string]any) //nolint:forcetypeassert // our own fixture
	file["size"] = file["size"].(float64) + 1      //nolint:forcetypeassert // our own fixture
	body, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fc.Raw().PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body),
	}); err != nil {
		t.Fatal(err)
	}

	_, err = extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, filepath.Join(t.TempDir(), "index"))
	if !errors.Is(err, extsort.ErrChunkSizeMismatch) {
		t.Fatalf("Run error = %v, want ErrChunkSizeMismatch", err)
	}
}

// splitS3URI splits "s3://bucket/key" into bucket and key.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func splitS3URI(t *testing.T, uri string) (string, string) {
	t.Helper()
	rest, ok := strings.CutPrefix(uri, "s3://")
	bucket, key, found := strings.Cut(rest, "/")
	if !ok || !found {
		t.Fatalf("not an s3 URI: %q", uri)
	}

	return bucket, key
}

// A build keeps its scratch (downloads, run files, MPHF scratch) beside
// the output, never in os.TempDir: TMPDIR here is read-only, and the
// output's parent holds only the index afterwards.
func TestPipelineRun_ScratchStaysBesideTheIndex(t *testing.T) {
	s := seedManifest(t)
	readOnly := t.TempDir()
	if err := os.Chmod(readOnly, 0o500); err != nil { //nolint:gosec // the test needs a directory nothing can write to
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(readOnly, 0o700) }) //nolint:gosec // restore so t.TempDir can clean up
	t.Setenv("TMPDIR", readOnly)

	outDir := filepath.Join(t.TempDir(), "index")
	if _, err := extsort.NewPipeline(extsort.DefaultConfig(), s.client).Run(t.Context(), s.manifest, outDir); err != nil {
		t.Fatalf("Run with a read-only TMPDIR: %v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(outDir))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "index" {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Errorf("output parent holds %v, want only the index", names)
	}
}

// TestPipelineRun_ExactUnderSmallMemoryLimit: a build that spills many
// runs under a small GOMEMLIMIT, from files whose keys come in order
// (ordered segments) and out of order, with objects in every tier and
// directories of a few objects in mixed tiers, gives every prefix the
// totals and per-tier counts of a direct count of the rows, and every
// prefix's totals are the sums of its tiers.
func TestPipelineRun_ExactUnderSmallMemoryLimit(t *testing.T) {
	type class struct{ storage, access string }
	classes := []class{
		{"STANDARD", ""},
		{"STANDARD_IA", ""},
		{"ONEZONE_IA", ""},
		{"GLACIER_IR", ""},
		{"GLACIER", ""},
		{"DEEP_ARCHIVE", ""},
		{"REDUCED_REDUNDANCY", ""},
		{"EXPRESS_ONEZONE", ""},
		{"OUTPOSTS", ""},
		{"SNOW", ""},
		{"INTELLIGENT_TIERING", "FREQUENT"},
		{"INTELLIGENT_TIERING", "INFREQUENT"},
		{"INTELLIGENT_TIERING", "ARCHIVE_INSTANT_ACCESS"},
		{"INTELLIGENT_TIERING", "ARCHIVE"},
		{"INTELLIGENT_TIERING", "DEEP_ARCHIVE"},
	}
	type tierKey struct {
		prefix string
		tier   tiers.ID
	}
	want := map[tierKey]format.TierBreakdown{}
	rng := rand.New(rand.NewPCG(21, 22))
	const numFiles, dirsPerFile = 12, 6000
	files := make([]csvFile, numFiles)
	for f := range files {
		var keys []string
		for d := range dirsPerFile {
			for o := range 1 + (f+d)%3 {
				keys = append(keys, fmt.Sprintf("team-%02d/day-%03d/upload-%05d/part-%d.bin", d%17, f*7+d%5, f*dirsPerFile+d, o))
			}
		}
		if f%2 == 0 {
			slices.Sort(keys)
		} else {
			rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
		}
		rows := make([][]string, len(keys))
		for i, key := range keys {
			c := classes[rng.IntN(len(classes))]
			size := uint64(rng.IntN(1 << 18))
			rows[i] = []string{"src", key, strconv.FormatUint(size, 10), c.storage, c.access}
			id, err := tiers.FromS3(c.storage, c.access)
			if err != nil {
				t.Fatal(err)
			}
			tier := tiers.Resolve(id, size)
			prefixes := []string{""}
			for j := range len(key) {
				if key[j] == '/' {
					prefixes = append(prefixes, key[:j+1])
				}
			}
			for _, p := range prefixes {
				tb := want[tierKey{p, tier}]
				tb.ObjectCount++
				tb.Bytes += size
				want[tierKey{p, tier}] = tb
			}
		}
		files[f] = csvFile{key: fmt.Sprintf("inv/data/part-%02d.csv.gz", f), rows: rows}
	}
	fc := s3test.FetchClient(t)
	manifest := uploadCSVFiles(t, fc, true, "Bucket, Key, Size, StorageClass, IntelligentTieringAccessTier", files)

	prevProcs := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(prevProcs)
	prevLimit := debug.SetMemoryLimit(32 << 20)
	defer debug.SetMemoryLimit(prevLimit)
	outDir := filepath.Join(t.TempDir(), "index")
	res, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(t.Context(), manifest, outDir)
	debug.SetMemoryLimit(prevLimit)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	t.Logf("%d run files, %d memory runs, %d merge input rows for %d prefixes",
		res.RunFilesCreated, res.MemoryRuns, res.MergeInputRows, res.PrefixCount)
	if res.RunFilesCreated == 0 {
		t.Fatal("the build spilled no run file; the test needs spills")
	}

	idx, err := indexread.Open(outDir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	got := map[tierKey]format.TierBreakdown{}
	for pos := range idx.Count() {
		prefix, err := idx.PrefixString(pos)
		if err != nil {
			t.Fatal(err)
		}
		st := idx.Stats(pos)
		var objects, size uint64
		for _, tb := range idx.TierBreakdown(pos) {
			objects += tb.ObjectCount
			size += tb.Bytes
			got[tierKey{prefix, tb.TierID}] = format.TierBreakdown{ObjectCount: tb.ObjectCount, Bytes: tb.Bytes}
		}
		if objects != st.ObjectCount || size != st.TotalBytes {
			t.Fatalf("prefix %q: %d objects, %d bytes; its tiers add up to %d, %d", prefix, st.ObjectCount, st.TotalBytes, objects, size)
		}
	}
	if len(got) != len(want) {
		t.Errorf("index has %d prefix-tier pairs, a direct count %d", len(got), len(want))
	}
	for k, w := range want {
		if g := got[k]; g != w {
			t.Errorf("prefix %q tier %d: got %+v, want %+v", k.prefix, k.tier, g, w)
		}
	}
}

// TestPipelineRun_ResidualsInMemoryMatchSpilled: workers' last states
// merged from memory build exactly the index they build when heap
// pressure sends them to run files instead.
func TestPipelineRun_ResidualsInMemoryMatchSpilled(t *testing.T) {
	s := seedManifest(t)
	build := func(memoryLimit int64) (*extsort.Result, string) {
		t.Helper()
		outDir := filepath.Join(t.TempDir(), "index")
		if memoryLimit > 0 {
			prev := debug.SetMemoryLimit(memoryLimit)
			defer debug.SetMemoryLimit(prev)
		}
		res, err := extsort.NewPipeline(extsort.DefaultConfig(), s.client).Run(t.Context(), s.manifest, outDir)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}

		return res, outDir
	}
	inMemory, memDir := build(0)
	if inMemory.MemoryRuns == 0 || inMemory.RunFilesCreated != 0 {
		t.Fatalf("without pressure: %d memory runs, %d run files; want the last states in memory", inMemory.MemoryRuns, inMemory.RunFilesCreated)
	}
	spilled, fileDir := build(1) // every heap reading is pressure
	if spilled.MemoryRuns != 0 || spilled.RunFilesCreated == 0 {
		t.Fatalf("under pressure: %d memory runs, %d run files; want run files", spilled.MemoryRuns, spilled.RunFilesCreated)
	}
	// Every prefix is in at least one run and at most in all of them.
	for name, res := range map[string]*extsort.Result{"in memory": inMemory, "spilled": spilled} {
		runs := uint64(res.MemoryRuns + res.RunFilesCreated)
		if res.MergeInputRows < res.PrefixCount || res.MergeInputRows > runs*res.PrefixCount {
			t.Errorf("%s: %d merge input rows for %d prefixes in %d runs", name, res.MergeInputRows, res.PrefixCount, runs)
		}
	}

	a, err := indexread.Open(memDir)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := indexread.Open(fileDir)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if a.Count() != b.Count() || a.Count() == 0 {
		t.Fatalf("prefix counts %d and %d", a.Count(), b.Count())
	}
	for pos := range a.Count() {
		pa, errA := a.PrefixString(pos)
		pb, errB := b.PrefixString(pos)
		if errA != nil || errB != nil || pa != pb || a.Stats(pos) != b.Stats(pos) || !indexread.TiersEqual(a.TierBreakdown(pos), b.TierBreakdown(pos)) {
			t.Fatalf("position %d: %q %+v vs %q %+v (%v, %v)", pos, pa, a.Stats(pos), pb, b.Stats(pos), errA, errB)
		}
	}
}

// Parquet chunks, which need random access, still download to
// scratch, and a build cancelled while they download ahead of the
// workers leaves none there: a fetcher holding one when the build stops
// removes it. The build is cancelled only once a download is seen, so
// one that never appears fails the test.
func TestPipelineRun_CancelledIngestLeavesNoChunks(t *testing.T) {
	raw := s3test.RawClient(t)
	bucket := s3test.Bucket(t, raw)
	info, err := seeder.UploadMultiChunkInventory(t.Context(), raw, seeder.Config{
		Target:  seeder.TargetS3,
		Objects: 20_000,
		Preset:  "small",
		Seed:    11,
		Logger:  zerolog.Nop(),
		Format:  seeder.FormatParquet,
	}, seeder.S3Config{Bucket: bucket, Prefix: "inv/", SrcBucket: "src"}, 1, 11, time.Now().UTC().Truncate(time.Minute), 4*runtime.NumCPU())
	if err != nil {
		t.Fatalf("UploadMultiChunkInventory: %v", err)
	}

	scratch := t.TempDir()
	cfg := extsort.DefaultConfig()
	cfg.TempDir = scratch
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		// Cancel once downloads are under way.
		for ctx.Err() == nil {
			if matches, _ := filepath.Glob(filepath.Join(scratch, "s3download-*.tmp")); len(matches) > 0 {
				time.Sleep(20 * time.Millisecond)
				cancel()

				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	fc := s3test.SlowFetchClient(t, 5*time.Millisecond, 512<<10)
	if _, err := extsort.NewPipeline(cfg, fc).Run(ctx, info.Path, filepath.Join(t.TempDir(), "index")); err == nil {
		t.Fatal("Run succeeded although it was cancelled mid-ingest")
	}
	if left, _ := filepath.Glob(filepath.Join(scratch, "s3download-*.tmp")); len(left) != 0 {
		t.Errorf("%d downloaded chunks left in scratch after the cancelled build", len(left))
	}
}

// TestPipelineRun_CancelWaitsForDownloads cancels a build while a CSV
// chunk's GET is stalled and checks Run returns only after every GET
// has unwound, never while one may still be running.
func TestPipelineRun_CancelWaitsForDownloads(t *testing.T) {
	raw := s3test.RawClient(t)
	bucket := s3test.Bucket(t, raw)
	info, err := seeder.UploadMultiChunkInventory(t.Context(), raw, seeder.Config{
		Target:  seeder.TargetS3,
		Objects: 2_000,
		Preset:  "small",
		Seed:    12,
		Logger:  zerolog.Nop(),
	}, seeder.S3Config{Bucket: bucket, Prefix: "inv/", SrcBucket: "src"}, 1, 12, time.Now().UTC().Truncate(time.Minute), 4)
	if err != nil {
		t.Fatalf("UploadMultiChunkInventory: %v", err)
	}

	scratch := t.TempDir()
	cfg := extsort.DefaultConfig()
	cfg.TempDir = scratch
	fc, gate := s3test.GatedFetchClient(t, "/data/")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, runErr := extsort.NewPipeline(cfg, fc).Run(ctx, info.Path, filepath.Join(t.TempDir(), "index"))
		done <- runErr
	}()

	select {
	case <-gate.Stalled():
	case runErr := <-done:
		t.Fatalf("Run returned before any chunk download started: %v", runErr)
	}
	cancel()

	const grace = 300 * time.Millisecond
	select {
	case <-done:
		t.Fatal("Run returned while a chunk download was still in flight")
	case <-time.After(grace):
	}
	gate.Open()
	if runErr := <-done; runErr == nil {
		t.Fatal("Run succeeded although it was cancelled mid-ingest")
	}
	if left, _ := filepath.Glob(filepath.Join(scratch, "s3download-*.tmp")); len(left) != 0 {
		t.Errorf("%d downloaded chunks left in scratch after the cancelled build", len(left))
	}
}
