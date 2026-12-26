package extsort

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/eunmann/s3-inv-db/pkg/s3fetch"
	"github.com/eunmann/s3-inv-db/pkg/s3inventory"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

// rangeS3 is an HTTP client that answers every GET with a range of data.
// Throttle, when set, says whether to answer a range's try, from 1, with
// a 503 instead.
type rangeS3 struct {
	throttle func(rng string, try int) bool
	tries    map[string]int
	data     []byte
	mu       sync.Mutex
}

func (s *rangeS3) Do(req *http.Request) (*http.Response, error) {
	rng := req.Header.Get("Range")
	if s.throttle != nil {
		s.mu.Lock()
		s.tries[rng]++
		try := s.tries[rng]
		s.mu.Unlock()
		if s.throttle(rng, try) {
			const slowDown = `<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>`

			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader(slowDown)), Request: req}, nil
		}
	}
	size := int64(len(s.data))
	var start, last int64
	if n, _ := fmt.Sscanf(rng, "bytes=%d-%d", &start, &last); n == 1 {
		start, last = max(size+start, 0), size-1
	}
	body := s.data[start : last+1]

	return &http.Response{
		StatusCode: http.StatusPartialContent,
		Header: http.Header{
			"Etag":          {`"e1"`},
			"Content-Range": {fmt.Sprintf("bytes %d-%d/%d", start, last, size)},
		},
		ContentLength: int64(len(body)),
		Body:          io.NopCloser(bytes.NewReader(body)),
		Request:       req,
	}, nil
}

func (s *rangeS3) client() *s3fetch.Client {
	return s3fetch.NewClientWithConfig(aws.Config{
		Region: "us-east-1", Credentials: aws.AnonymousCredentials{}, HTTPClient: s,
		Retryer: func() aws.Retryer {
			return retry.NewStandard(func(o *retry.StandardOptions) {
				o.Backoff = retry.BackoffDelayerFunc(func(int, error) (time.Duration, error) { return 0, nil })
			})
		},
	})
}

type versionRow struct {
	Bucket         string `parquet:"bucket,dict"`
	Key            string `parquet:"key"`
	VersionID      string `parquet:"version_id,optional"`
	IsLatest       bool   `parquet:"is_latest"`
	IsDeleteMarker bool   `parquet:"is_delete_marker"`
	Size           int64  `parquet:"size,optional"`
	ETag           string `parquet:"e_tag,optional"`
	StorageClass   string `parquet:"storage_class,optional,dict"`
	AccessTier     string `parquet:"intelligent_tiering_access_tier,optional,dict"`
}

type keySizeRow struct {
	ETag string `parquet:"e_tag"`
	Key  string `parquet:"key"`
	Size int64  `parquet:"size"`
}

func versionRows(n int) []versionRow {
	rnd := rand.New(rand.NewPCG(1, 2))
	rows := make([]versionRow, n)
	for i := range rows {
		rows[i] = versionRow{
			Bucket: "src", Key: fmt.Sprintf("dir%03d/%08x/obj-%d", i%97, rnd.Uint32(), i),
			VersionID: fmt.Sprintf("%016x%016x", rnd.Uint64(), rnd.Uint64()), IsLatest: i%3 != 0, IsDeleteMarker: i%50 == 0,
			Size: rnd.Int64N(1 << 40), ETag: fmt.Sprintf("%016x%016x", rnd.Uint64(), rnd.Uint64()),
			StorageClass: []string{"STANDARD", "GLACIER", "INTELLIGENT_TIERING"}[i%3],
		}
		if i%3 == 2 {
			rows[i].AccessTier = "FREQUENT"
		}
	}

	return rows
}

func writeParquet[T any](t *testing.T, rows []T, opts ...parquet.WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := parquet.Write(&buf, rows, append(opts, parquet.Compression(&parquet.Snappy))...); err != nil {
		t.Fatal(err)
	}

	return buf.Bytes()
}

// parquetFooter returns data's footer and where it starts.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func parquetFooter(t *testing.T, data []byte) (*format.FileMetaData, int) {
	t.Helper()
	end := len(data) - 8
	start := end - int(binary.LittleEndian.Uint32(data[end:]))
	meta := new(format.FileMetaData)
	if err := thrift.Unmarshal(new(thrift.CompactProtocol), data[start:end], meta); err != nil {
		t.Fatal(err)
	}

	return meta, start
}

func withFooter(t *testing.T, body []byte, meta *format.FileMetaData) []byte {
	t.Helper()
	footer, err := thrift.Marshal(new(thrift.CompactProtocol), meta)
	if err != nil {
		t.Fatal(err)
	}
	out := append(bytes.Clone(body), footer...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(footer)))

	return append(out, "PAR1"...)
}

// reverseChunks writes data's column chunks in the opposite order, the
// last row group's last column first.
func reverseChunks(t *testing.T, data []byte) []byte {
	t.Helper()
	meta, _ := parquetFooter(t, data)
	body := []byte("PAR1")
	for _, v := range slices.Backward(meta.RowGroups) {
		for c := len(v.Columns) - 1; c >= 0; c-- {
			m := &v.Columns[c].MetaData
			start := m.DataPageOffset
			if m.DictionaryPageOffset != 0 {
				start = m.DictionaryPageOffset
			}
			moved := int64(len(body)) - start
			body = append(body, data[start:start+m.TotalCompressedSize]...)
			m.DataPageOffset += moved
			if m.DictionaryPageOffset != 0 {
				m.DictionaryPageOffset += moved
			}
		}
	}

	return withFooter(t, body, meta)
}

func readRows(t *testing.T, r *s3inventory.ParquetReader) []s3inventory.Row {
	t.Helper()
	var rows []s3inventory.Row
	for {
		row, err := r.Next()
		if errors.Is(err, io.EOF) {
			return rows
		}
		if err != nil {
			t.Fatal(err)
		}
		row.Key, row.StorageClass, row.AccessTier = strings.Clone(row.Key), strings.Clone(row.StorageClass), strings.Clone(row.AccessTier)
		rows = append(rows, row)
	}
}

// Every file reads to the same rows by range as whole, in the GETs and
// bytes its layout needs.
func TestOpenParquetColumns_ReadsAsTheWholeFile(t *testing.T) {
	keySizes := make([]keySizeRow, 30_000)
	for i, v := range versionRows(len(keySizes)) {
		keySizes[i] = keySizeRow{v.ETag, v.Key, v.Size}
	}
	big := writeParquet(t, versionRows(60_000))
	groups := writeParquet(t, versionRows(60_000), parquet.MaxRowsPerRowGroup(20_000))
	manyGroups := writeParquet(t, versionRows(60_000), parquet.MaxRowsPerRowGroup(150))
	if _, start := parquetFooter(t, manyGroups); len(manyGroups)-start < 128<<10 {
		t.Fatalf("a footer of %d bytes fits in the kept end", len(manyGroups)-start)
	}
	for name, c := range map[string]struct {
		data     []byte
		maxGets  int
		maxBytes int
	}{
		"one_row_group":      {big, 5, len(big) / 3}, // the end, keys, is_latest with is_delete_marker, sizes, classes with tiers
		"row_groups":         {groups, 1 + 3*4, len(groups) / 3},
		"footer_over_tail":   {manyGroups, 2 + len(manyGroups)/(200<<10), len(manyGroups)}, // joined into runs
		"chunks_reversed":    {reverseChunks(t, groups), 1 + 3*4, len(groups) / 3},
		"no_optional_column": {writeParquet(t, keySizes), 3, 1 << 20},
		"one_row":            {writeParquet(t, versionRows(1)), 1, 64 << 10},
		"no_rows":            {writeParquet(t, versionRows(0)), 1, 64 << 10},
		"small":              {writeParquet(t, versionRows(500)), 1, 64 << 10},
	} {
		t.Run(name, func(t *testing.T) {
			whole, err := s3inventory.NewParquetReaderFromReaderAt(bytes.NewReader(c.data), int64(len(c.data)))
			if err != nil {
				t.Fatal(err)
			}
			want := readRows(t, whole)

			srv := &rangeS3{data: c.data}
			ranges, err := srv.client().OpenRanges(t.Context(), "bkt", "key")
			if err != nil {
				t.Fatal(err)
			}
			defer ranges.Close()
			reader, err := openParquetColumns(ranges)
			if err != nil {
				t.Fatal(err)
			}
			got := readRows(t, reader)
			if len(got) != len(want) {
				t.Fatalf("%d rows, want %d", len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("row %d = %+v, want %+v", i, got[i], want[i])
				}
			}
			gets, downloaded := ranges.Requests()
			t.Logf("%d GETs, %d of %d bytes", gets, downloaded, len(c.data))
			if int(gets) > c.maxGets {
				t.Errorf("%d GETs, want at most %d", gets, c.maxGets)
			}
			if int(downloaded) > c.maxBytes {
				t.Errorf("downloaded %d bytes of %d, want at most %d", downloaded, len(c.data), c.maxBytes)
			}
		})
	}
}

// A footer that puts a column outside the file fails.
func TestOpenParquetColumns_BadFooterFails(t *testing.T) {
	for name, edit := range map[string]func(*format.ColumnMetaData){
		"past_the_end":   func(m *format.ColumnMetaData) { m.TotalCompressedSize = 1 << 40 },
		"negative_start": func(m *format.ColumnMetaData) { m.DataPageOffset, m.DictionaryPageOffset = -5, 0 },
		"negative_size":  func(m *format.ColumnMetaData) { m.TotalCompressedSize = -5 },
		"overflow":       func(m *format.ColumnMetaData) { m.TotalCompressedSize = 1<<63 - 1 },
	} {
		t.Run(name, func(t *testing.T) {
			data := writeParquet(t, versionRows(500))
			meta, start := parquetFooter(t, data)
			edit(&meta.RowGroups[0].Columns[1].MetaData)
			srv := &rangeS3{data: withFooter(t, data[:start], meta)}
			ranges, err := srv.client().OpenRanges(t.Context(), "bkt", "key")
			if err != nil {
				t.Fatal(err)
			}
			defer ranges.Close()
			if _, err := openParquetColumns(ranges); err == nil {
				t.Error("opened a file whose key column is outside it")
			}
		})
	}
}

// A throttled GET is retried by the SDK; one throttled every time fails
// the read once the SDK's attempts are spent.
func TestOpenParquetColumns_Throttled(t *testing.T) {
	data := writeParquet(t, versionRows(60_000))
	read := func(srv *rangeS3) error {
		ranges, err := srv.client().OpenRanges(t.Context(), "bkt", "key")
		if err != nil {
			return err //nolint:wrapcheck // the test checks for any error
		}
		defer ranges.Close()
		reader, err := openParquetColumns(ranges)
		if err != nil {
			return err
		}
		for {
			if _, err := reader.Next(); errors.Is(err, io.EOF) {
				return nil
			} else if err != nil {
				return err //nolint:wrapcheck // the test checks for any error
			}
		}
	}

	twice := &rangeS3{data: data, tries: map[string]int{}, throttle: func(_ string, try int) bool { return try < 3 }}
	if err := read(twice); err != nil {
		t.Errorf("each GET throttled twice: %v", err)
	}
	columns := &rangeS3{data: data, tries: map[string]int{}, throttle: func(rng string, _ int) bool { return !strings.HasPrefix(rng, "bytes=-") }}
	if err := read(columns); err == nil {
		t.Error("every GET of a column throttled, and the file read")
	} else if !strings.Contains(err.Error(), "SlowDown") {
		t.Errorf("err = %v, want S3's SlowDown", err)
	}
}
