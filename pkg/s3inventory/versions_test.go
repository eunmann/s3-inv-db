package s3inventory_test

import (
	"bytes"
	"encoding/csv"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/s3inventory"
	"github.com/parquet-go/parquet-go"
)

// specialKeys exercise S3 Inventory's CSV key encoding: spaces, a literal
// '+', '%', unicode, and characters that need quoting in CSV.
//

var specialKeys = []string{
	"plain/key.txt",
	"my folder/a b.txt",
	"plus/a+b.txt",
	"percent/100%.txt",
	"données/été.csv",
	`quote/"x",y.txt`,
}

// encodeCSVKey mirrors what S3 Inventory writes for a key in CSV.
func encodeCSVKey(k string) string {
	return strings.ReplaceAll(url.QueryEscape(k), "%2F", "/")
}

func readAllRows(t *testing.T, r s3inventory.Reader) []s3inventory.Row {
	t.Helper()
	var out []s3inventory.Row
	for {
		row, err := r.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		// The row's strings view the reader's buffers until the next call.
		row.Key = strings.Clone(row.Key)
		row.StorageClass = strings.Clone(row.StorageClass)
		row.AccessTier = strings.Clone(row.AccessTier)
		out = append(out, row)
	}
}

func csvBytes(t *testing.T, records [][]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	if err := w.WriteAll(records); err != nil {
		t.Fatalf("write csv: %v", err)
	}

	return buf.Bytes()
}

func TestCSVReader_DecodesURLEncodedKeys(t *testing.T) {
	records := make([][]string, 0, len(specialKeys))
	for _, k := range specialKeys {
		records = append(records, []string{encodeCSVKey(k), "1"})
	}
	r := mustCSVReader(t, bytes.NewReader(csvBytes(t, records)),
		s3inventory.CSVReaderConfig{KeyCol: s3inventory.ColumnAt(0), SizeCol: s3inventory.ColumnAt(1)})

	rows := readAllRows(t, r)
	if len(rows) != len(specialKeys) {
		t.Fatalf("got %d rows, want %d", len(rows), len(specialKeys))
	}
	for i, want := range specialKeys {
		if rows[i].Key != want {
			t.Errorf("row %d key = %q, want %q", i, rows[i].Key, want)
		}
	}
}

func TestCSVReader_KeepsUndecodableKeyVerbatim(t *testing.T) {
	data := csvBytes(t, [][]string{{"bad%zz/key", "5"}, {"ok%20key", "6"}})
	r := mustCSVReader(t, bytes.NewReader(data),
		s3inventory.CSVReaderConfig{KeyCol: s3inventory.ColumnAt(0), SizeCol: s3inventory.ColumnAt(1)})

	rows := readAllRows(t, r)
	if len(rows) != 2 || rows[0].Key != "bad%zz/key" || rows[1].Key != "ok key" {
		t.Fatalf("rows = %+v", rows)
	}
	if got := r.Anomalies().UndecodableKeys; got != 1 {
		t.Errorf("Anomalies().UndecodableKeys = %d, want 1", got)
	}
}

func TestCSVReader_SkipsDeleteMarkers(t *testing.T) {
	// Key, Size, IsLatest, IsDeleteMarker — the all-versions layout.
	data := csvBytes(t, [][]string{
		{"a/live.txt", "10", "true", "false"},
		{"a/old.txt", "20", "false", "false"},
		{"a/gone.txt", "", "true", "true"},
		{"a/gone2.txt", "", "false", "TRUE"},
	})
	r := mustCSVReader(t, bytes.NewReader(data),
		s3inventory.CSVReaderConfig{KeyCol: s3inventory.ColumnAt(0), SizeCol: s3inventory.ColumnAt(1), DeleteMarkerCol: s3inventory.ColumnAt(3)})

	rows := readAllRows(t, r)
	if len(rows) != 2 || rows[0].Key != "a/live.txt" || rows[1].Key != "a/old.txt" {
		t.Fatalf("rows = %+v, want the two stored versions only", rows)
	}
	if a := r.Anomalies(); a.Total() != 0 {
		t.Errorf("delete markers counted as anomalies: %s", a)
	}
}

type versionedRecord struct {
	Key            string `parquet:"key"`
	Size           int64  `parquet:"size,optional"`
	IsLatest       bool   `parquet:"is_latest"`
	IsDeleteMarker bool   `parquet:"is_delete_marker"`
}

func openParquet(t *testing.T, rows any) *s3inventory.ParquetReader {
	t.Helper()
	path := filepath.Join(t.TempDir(), "inv.parquet")
	var err error
	switch v := rows.(type) {
	case []versionedRecord:
		err = parquet.WriteFile(path, v)
	case []S3InventoryRecord:
		err = parquet.WriteFile(path, v)
	case []nullableRecord:
		err = parquet.WriteFile(path, v)
	case []optionalLatestRecord:
		err = parquet.WriteFile(path, v)
	case []textLatestRecord:
		err = parquet.WriteFile(path, v)
	}
	if err != nil {
		t.Fatalf("write parquet: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	r, err := s3inventory.NewParquetReaderFromReaderAt(f, info.Size())
	if err != nil {
		t.Fatalf("NewParquetReaderFromReaderAt: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })

	return r
}

func TestParquetReader_SkipsDeleteMarkers(t *testing.T) {
	r := openParquet(t, []versionedRecord{
		{Key: "a/live.txt", Size: 10, IsLatest: true},
		{Key: "a/gone.txt", IsLatest: true, IsDeleteMarker: true},
		{Key: "a/old.txt", Size: 20},
	})

	rows := readAllRows(t, r)
	if len(rows) != 2 || rows[0].Key != "a/live.txt" || rows[1].Key != "a/old.txt" {
		t.Fatalf("rows = %+v, want the two stored versions only", rows)
	}
}

// The same bucket inventoried as CSV (encoded keys) and Parquet (raw
// keys) must produce identical rows.
func TestCSVAndParquet_SameKeysForSpecialCharacters(t *testing.T) {
	records := make([][]string, 0, len(specialKeys))
	pq := make([]S3InventoryRecord, 0, len(specialKeys))
	for i, k := range specialKeys {
		records = append(records, []string{encodeCSVKey(k), strconv.Itoa(i + 1)})
		pq = append(pq, S3InventoryRecord{Key: k, Size: int64(i + 1)})
	}
	csvRows := readAllRows(t, mustCSVReader(t, bytes.NewReader(csvBytes(t, records)),
		s3inventory.CSVReaderConfig{KeyCol: s3inventory.ColumnAt(0), SizeCol: s3inventory.ColumnAt(1)}))
	pqRows := readAllRows(t, openParquet(t, pq))

	if len(csvRows) != len(pqRows) {
		t.Fatalf("CSV %d rows, Parquet %d rows", len(csvRows), len(pqRows))
	}
	for i := range csvRows {
		if csvRows[i].Key != pqRows[i].Key || csvRows[i].Size != pqRows[i].Size {
			t.Errorf("row %d: CSV %+v, Parquet %+v", i, csvRows[i], pqRows[i])
		}
	}
}

// TestCSVReader_CountsEveryAnomaly: a short row and an empty key are
// skipped, a bad size is indexed as 0, and each is counted.
func TestCSVReader_CountsEveryAnomaly(t *testing.T) {
	data := csvBytes(t, [][]string{
		{"a/ok.txt", "10"},
		{"a/short.txt"},
		{"", "5"},
		{"a/bad-size.txt", "12x"},
	})
	r := mustCSVReader(t, bytes.NewReader(data),
		s3inventory.CSVReaderConfig{KeyCol: s3inventory.ColumnAt(0), SizeCol: s3inventory.ColumnAt(1)})

	rows := readAllRows(t, r)
	if len(rows) != 2 || rows[0].Key != "a/ok.txt" || rows[1].Key != "a/bad-size.txt" || rows[1].Size != 0 {
		t.Fatalf("rows = %+v", rows)
	}
	want := s3inventory.Anomalies{ShortRows: 1, MissingKeys: 1, BadSizes: 1}
	if got := r.Anomalies(); got != want {
		t.Errorf("Anomalies() = %+v, want %+v", got, want)
	}
}

// nullableRecord writes truly null keys and sizes (pointer fields).
type nullableRecord struct {
	Key            *string `parquet:"key,optional"`
	Size           *int64  `parquet:"size,optional"`
	IsDeleteMarker bool    `parquet:"is_delete_marker"`
}

// TestParquetReader_CountsNullKeysAndSizes: a null key is skipped and a
// null size indexed as 0, each counted; a delete marker's null size is
// not an anomaly.
func TestParquetReader_CountsNullKeysAndSizes(t *testing.T) {
	str := func(s string) *string { return &s }
	i64 := func(n int64) *int64 { return &n }
	r := openParquet(t, []nullableRecord{
		{Key: str("a/ok.txt"), Size: i64(10)},
		{Key: nil, Size: i64(5)},
		{Key: str("a/no-size.txt"), Size: nil},
		{Key: str("a/gone.txt"), Size: nil, IsDeleteMarker: true},
		{Key: str("a/empty.txt"), Size: i64(0)},
	})

	rows := readAllRows(t, r)
	if len(rows) != 3 || rows[0].Key != "a/ok.txt" || rows[1].Key != "a/no-size.txt" || rows[2].Key != "a/empty.txt" {
		t.Fatalf("rows = %+v", rows)
	}
	want := s3inventory.Anomalies{MissingKeys: 1, BadSizes: 1}
	if got := r.Anomalies(); got != want {
		t.Errorf("Anomalies() = %+v, want %+v", got, want)
	}
}

// optionalLatestRecord writes is_latest as null when nil.
type optionalLatestRecord struct {
	Key      string `parquet:"key"`
	Size     int64  `parquet:"size"`
	IsLatest *bool  `parquet:"is_latest,optional"`
}

// textLatestRecord writes is_latest as text.
type textLatestRecord struct {
	Key       string `parquet:"key"`
	Size      int64  `parquet:"size"`
	IsLatest  string `parquet:"is_latest"`
	VersionID string `parquet:"version_id"`
}

// TestNoncurrentVersions: IsLatest marks noncurrent versions in both
// formats, however it is written; a value that doesn't say is an anomaly,
// not a current object passed off as exact.
func TestNoncurrentVersions(t *testing.T) {
	yes, no := true, false
	csvLatest := func(cells ...string) s3inventory.Reader {
		records := make([][]string, 0, len(cells))
		for i, c := range cells {
			records = append(records, []string{"k" + strconv.Itoa(i), "1", c})
		}

		return mustCSVReader(t, bytes.NewReader(csvBytes(t, records)), s3inventory.CSVReaderConfig{
			KeyCol: s3inventory.ColumnAt(0), SizeCol: s3inventory.ColumnAt(1), IsLatestCol: s3inventory.ColumnAt(2),
		})
	}
	for name, tc := range map[string]struct {
		reader s3inventory.Reader
		want   []bool
		bad    uint64
	}{
		"csv":              {csvLatest("true", "false", "TRUE", " False "), []bool{false, true, false, true}, 0},
		"csv, unreadable":  {csvLatest("", "0", "false"), []bool{false, false, true}, 2},
		"parquet":          {openParquet(t, []versionedRecord{{Key: "a", Size: 1, IsLatest: true}, {Key: "b", Size: 1}}), []bool{false, true}, 0},
		"parquet, null":    {openParquet(t, []optionalLatestRecord{{Key: "a", IsLatest: &yes}, {Key: "b"}, {Key: "c", IsLatest: &no}}), []bool{false, false, true}, 1},
		"parquet, as text": {openParquet(t, []textLatestRecord{{Key: "a", IsLatest: "true"}, {Key: "b", IsLatest: "false"}, {Key: "c", IsLatest: "?"}}), []bool{false, true, false}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			var got []bool
			for _, row := range readAllRows(t, tc.reader) {
				got = append(got, row.Noncurrent)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("noncurrent = %v, want %v", got, tc.want)
			}
			if a := tc.reader.Anomalies(); a != (s3inventory.Anomalies{BadIsLatest: tc.bad}) {
				t.Errorf("anomalies = %s, want %d bad IsLatest", a, tc.bad)
			}
			if c := tc.reader.Columns(); !c.AllVersions || !c.IsLatest || c.StorageClass {
				t.Errorf("columns = %+v, want all versions with IsLatest and no class", c)
			}
		})
	}
}

// TestShortRowWithoutIsLatest: a CSV row that ends before IsLatest
// doesn't say either.
func TestShortRowWithoutIsLatest(t *testing.T) {
	r := mustCSVReader(t, strings.NewReader("k,1\n"), s3inventory.CSVReaderConfig{
		KeyCol: s3inventory.ColumnAt(0), SizeCol: s3inventory.ColumnAt(1), IsLatestCol: s3inventory.ColumnAt(5),
	})
	if rows := readAllRows(t, r); len(rows) != 1 || rows[0].Noncurrent || r.Anomalies().BadIsLatest != 1 {
		t.Errorf("rows %+v, anomalies %s", rows, r.Anomalies())
	}
}

// TestColumnsOfACurrentInventory: without a version column nothing
// claims to list versions.
func TestColumnsOfACurrentInventory(t *testing.T) {
	r := openParquet(t, []S3InventoryRecord{{Key: "a", Size: 1}})
	if c := r.Columns(); c.AllVersions || c.IsLatest || !c.StorageClass {
		t.Errorf("columns = %+v", c)
	}
	csvReader := mustCSVReader(t, strings.NewReader(""), s3inventory.CSVReaderConfig{
		KeyCol: s3inventory.ColumnAt(0), SizeCol: s3inventory.ColumnAt(1), VersionIDCol: s3inventory.ColumnAt(2),
	})
	if c := csvReader.Columns(); c != (s3inventory.Columns{AllVersions: true}) {
		t.Errorf("columns with only VersionId = %+v", c)
	}
}
