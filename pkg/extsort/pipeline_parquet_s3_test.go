//go:build integration

package extsort_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/eunmann/s3-inv-db/internal/s3test"
	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/parquet-go/parquet-go"
)

// awsParquetSchema is the fileSchema AWS writes in a Parquet inventory's
// manifest: a Parquet message, not a column list.
const awsParquetSchema = "message s3.inventory { required binary bucket (UTF8); required binary key (UTF8); " +
	"optional binary version_id (UTF8); optional boolean is_latest; optional boolean is_delete_marker; " +
	"optional int64 size; optional int64 last_modified_date (TIMESTAMP_MILLIS); optional binary e_tag (UTF8); " +
	"optional binary storage_class (UTF8);}"

type parquetInventoryRow struct {
	Bucket       string `parquet:"bucket,dict"`
	Key          string `parquet:"key"`
	VersionID    string `parquet:"version_id,optional"`
	Size         int64  `parquet:"size"`
	ETag         string `parquet:"e_tag,optional"`
	StorageClass string `parquet:"storage_class,optional,dict"`
}

type parquetInventory struct {
	manifest string
	want     map[string]prefixTotals
	files    int64 // the data files' bytes
}

// parquetFileKey is the key of data file i.
func parquetFileKey(i int) string { return fmt.Sprintf("inv/data/part-%03d.parquet", i) }

func putBody(t *testing.T, raw *s3.Client, bucket, key string, body []byte) {
	t.Helper()
	if _, err := raw.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body),
	}); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

// uploadParquetInventory writes one data file of each row count, in row
// groups of 40,000, and a manifest.
func uploadParquetInventory(t *testing.T, raw *s3.Client, bucket string, rowCounts []int) parquetInventory {
	t.Helper()
	inv := parquetInventory{manifest: "s3://" + bucket + "/inv/manifest.json", want: map[string]prefixTotals{}}
	rnd := rand.New(rand.NewPCG(3, 4))
	files := make([]map[string]any, len(rowCounts))
	for c, n := range rowCounts {
		rows := make([]parquetInventoryRow, n)
		for i := range rows {
			key := fmt.Sprintf("dir%02d/sub%d/%08x-%03d-%06d.bin", c%7, i%3, rnd.Uint32(), c, i)
			rows[i] = parquetInventoryRow{
				Bucket: "src", Key: key, Size: rnd.Int64N(1 << 30), StorageClass: "STANDARD",
				VersionID: fmt.Sprintf("%016x%016x", rnd.Uint64(), rnd.Uint64()), ETag: fmt.Sprintf("%016x%016x", rnd.Uint64(), rnd.Uint64()),
			}
			for _, prefix := range ancestorPrefixes(key) {
				w := inv.want[prefix]
				w.objects++
				w.bytes += uint64(rows[i].Size)
				inv.want[prefix] = w
			}
		}
		var buf bytes.Buffer
		if err := parquet.Write(&buf, rows, parquet.Compression(&parquet.Snappy), parquet.MaxRowsPerRowGroup(40_000)); err != nil {
			t.Fatalf("write parquet: %v", err)
		}
		putBody(t, raw, bucket, parquetFileKey(c), buf.Bytes())
		files[c] = map[string]any{"key": parquetFileKey(c), "size": buf.Len()}
		inv.files += int64(buf.Len())
	}
	manifest, err := json.Marshal(map[string]any{
		"sourceBucket":      "src",
		"destinationBucket": "arn:aws:s3:::" + bucket,
		"version":           "2016-11-30",
		"fileFormat":        "Parquet",
		"fileSchema":        awsParquetSchema,
		"files":             files,
	})
	if err != nil {
		t.Fatal(err)
	}
	putBody(t, raw, bucket, "inv/manifest.json", manifest)

	return inv
}

// countedReads counts a body's bytes and whether it is still open.
type countedReads struct {
	io.ReadCloser

	bytes, open *atomic.Int64
	once        sync.Once
}

func (c *countedReads) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.bytes.Add(int64(n))

	return n, err //nolint:wrapcheck // io.Reader contract: io.EOF must pass through unwrapped
}

func (c *countedReads) Close() error {
	c.once.Do(func() { c.open.Add(-1) })

	return c.ReadCloser.Close() //nolint:wrapcheck // passes the transport's close error through
}

// A multi-chunk Parquet inventory behind an AWS-shaped manifest builds
// and every prefix's totals equal a direct count of the rows, also when
// every GET's body drops mid-way; the unread columns, most of the data,
// aren't downloaded, and scratch holds nothing afterwards.
func TestPipelineRun_ParquetInventory(t *testing.T) {
	raw := s3test.RawClient(t)
	bucket := s3test.Bucket(t, raw)
	rowCounts := []int{100_000, 45_000, 30_000, 5_000, 50, 50, 50, 1}
	inv := uploadParquetInventory(t, raw, bucket, rowCounts)

	for _, drop := range []bool{false, true} {
		t.Run(fmt.Sprintf("drops_%v", drop), func(t *testing.T) {
			var read, open, drops atomic.Int64
			var seen sync.Map
			fc := s3test.FaultyFetchClient(t, func(req *http.Request, body io.ReadCloser) io.ReadCloser {
				if !strings.Contains(req.URL.Path, "/data/") {
					return body
				}
				open.Add(1)
				body = &countedReads{ReadCloser: body, bytes: &read, open: &open}
				rng := req.Header.Get("Range")
				if _, again := seen.LoadOrStore(req.URL.Path+rng, true); !drop || again {
					return body
				}
				var start, last int64
				if n, _ := fmt.Sscanf(rng, "bytes=%d-%d", &start, &last); n != 2 || last-start < 10_000 {
					return body
				}
				drops.Add(1)

				return s3test.FailAfter(body, (last-start)*2/3, errDropped)
			})
			scratch := t.TempDir()
			cfg := extsort.DefaultConfig()
			cfg.TempDir = scratch
			outDir := filepath.Join(t.TempDir(), "index")
			if _, err := extsort.NewPipeline(cfg, fc).Run(t.Context(), inv.manifest, outDir); err != nil {
				t.Fatalf("Run: %v", err)
			}
			checkTotals(t, outDir, inv.want)
			if drop == (drops.Load() == 0) {
				t.Errorf("%d bodies dropped with drops %v", drops.Load(), drop)
			}
			if n := open.Load(); n != 0 {
				t.Errorf("%d bodies open after the build", n)
			}
			if got, limit := read.Load(), inv.files/2; got > limit {
				t.Errorf("read %d bytes of %d, want at most %d", got, inv.files, limit)
			}
			if left, _ := filepath.Glob(filepath.Join(scratch, "*")); len(left) != 0 {
				t.Errorf("left in scratch: %v", left)
			}
		})
	}
}

func checkTotals(t *testing.T, outDir string, want map[string]prefixTotals) {
	t.Helper()
	idx, err := indexread.Open(outDir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	if got := idx.Count(); got != uint64(len(want)) {
		t.Errorf("index has %d prefixes, want %d", got, len(want))
	}
	for prefix, w := range want {
		st, ok := idx.StatsForPrefix(prefix)
		if !ok || st.ObjectCount != w.objects || st.TotalBytes != w.bytes {
			t.Errorf("prefix %q = %+v (%v), want %d objects / %d bytes", prefix, st, ok, w.objects, w.bytes)
		}
	}
}

func isColumnGET(req *http.Request) bool {
	return strings.Contains(req.URL.Path, "/data/") && !strings.HasPrefix(req.Header.Get("Range"), "bytes=-")
}

// A column whose body always ends early, and a file replaced by another
// of the same size once its footer is read, fail the build and leave no
// index.
func TestPipelineRun_ParquetFaultsFail(t *testing.T) {
	raw := s3test.RawClient(t)
	for name, fault := range map[string]func(t *testing.T, bucket string) func(*http.Request, io.ReadCloser) io.ReadCloser{
		"cut": func(*testing.T, string) func(*http.Request, io.ReadCloser) io.ReadCloser {
			return func(req *http.Request, body io.ReadCloser) io.ReadCloser {
				if !isColumnGET(req) {
					return body
				}

				return s3test.FailAfter(body, 0, io.EOF)
			}
		},
		"replaced": func(t *testing.T, bucket string) func(*http.Request, io.ReadCloser) io.ReadCloser {
			t.Helper()
			var once sync.Once

			return func(req *http.Request, body io.ReadCloser) io.ReadCloser {
				if !strings.Contains(req.URL.Path, "/data/") {
					return body
				}
				once.Do(func() {
					out, err := raw.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(parquetFileKey(0))})
					if err != nil {
						t.Error(err)

						return
					}
					data, err := io.ReadAll(out.Body)
					if err != nil {
						t.Error(err)
					}
					data[len(data)/2] ^= 1
					putBody(t, raw, bucket, parquetFileKey(0), data)
				})

				return body
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			bucket := s3test.Bucket(t, raw)
			inv := uploadParquetInventory(t, raw, bucket, []int{60_000})
			outDir := filepath.Join(t.TempDir(), "index")
			_, err := extsort.NewPipeline(extsort.DefaultConfig(), s3test.FaultyFetchClient(t, fault(t, bucket))).
				Run(t.Context(), inv.manifest, outDir)
			if err == nil {
				t.Fatal("Run succeeded")
			}
			t.Log(err)
			if _, err := os.Stat(outDir); !os.IsNotExist(err) {
				t.Errorf("failed build left something at outDir: %v", err)
			}
		})
	}
}

// A build cancelled while its columns download returns only once every
// GET has ended.
func TestPipelineRun_CancelledParquetIngestEndsItsGETs(t *testing.T) {
	raw := s3test.RawClient(t)
	bucket := s3test.Bucket(t, raw)
	inv := uploadParquetInventory(t, raw, bucket, []int{45_000, 45_000, 45_000, 45_000})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var read, open, columns atomic.Int64
	fc := s3test.FaultyFetchClient(t, func(req *http.Request, body io.ReadCloser) io.ReadCloser {
		open.Add(1)
		if isColumnGET(req) && columns.Add(1) == 5 {
			cancel()
		}

		return &countedReads{ReadCloser: body, bytes: &read, open: &open}
	})
	_, err := extsort.NewPipeline(extsort.DefaultConfig(), fc).Run(ctx, inv.manifest, filepath.Join(t.TempDir(), "index"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run err = %v, want context.Canceled", err)
	}
	if n := open.Load(); n != 0 {
		t.Errorf("%d bodies open after Run returned", n)
	}
}

// ancestorPrefixes returns "" and every directory prefix of key.
func ancestorPrefixes(key string) []string {
	prefixes := []string{""}
	for i := range len(key) {
		if key[i] == '/' {
			prefixes = append(prefixes, key[:i+1])
		}
	}

	return prefixes
}
