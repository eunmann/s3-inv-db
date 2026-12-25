package s3inventory_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/benchutil"
	"github.com/eunmann/s3-inv-db/pkg/s3inventory"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/parquet-go/parquet-go"
)

// Test fixture keys shared between CSV and Parquet tests so changes
// stay in sync; also satisfies goconst.
const (
	testKeyABC      = "a/b/c.txt"
	testKeyDE       = "d/e.txt"
	storageStandard = "STANDARD"
)

func TestCSVInventoryReader(t *testing.T) {
	csv := testKeyABC + ",100,STANDARD,\n" + testKeyDE + ",200,GLACIER,\n"
	r := mustCSVReader(t, bytes.NewReader([]byte(csv)), s3inventory.CSVReaderConfig{
		NumCols:       4,
		KeyCol:        s3inventory.ColumnAt(0),
		SizeCol:       s3inventory.ColumnAt(1),
		StorageCol:    s3inventory.ColumnAt(2),
		AccessTierCol: s3inventory.ColumnAt(3),
	})

	row, err := r.Next()
	if err != nil {
		t.Fatalf("Next failed: %v", err)
	}
	if row.Key != testKeyABC || row.Size != 100 || row.StorageClass != storageStandard {
		t.Errorf("got %+v, want {Key:%s Size:100 StorageClass:STANDARD}", row, testKeyABC)
	}

	row, err = r.Next()
	if err != nil {
		t.Fatalf("Next failed: %v", err)
	}
	if row.Key != testKeyDE || row.Size != 200 || row.StorageClass != "GLACIER" {
		t.Errorf("got %+v, want {Key:%s Size:200 StorageClass:GLACIER}", row, testKeyDE)
	}

	_, err = r.Next()
	if !errors.Is(err, io.EOF) {
		t.Errorf("expected EOF, got %v", err)
	}
}

func TestCSVInventoryReader_MalformedRowCount(t *testing.T) {
	// Two malformed sizes ("abc", "") and one good row.
	csvData := "k1,abc,STANDARD,\n" +
		"k2,100,STANDARD,\n" +
		"k3,not-a-number,GLACIER,\n"
	r := mustCSVReader(t, bytes.NewReader([]byte(csvData)), s3inventory.CSVReaderConfig{
		NumCols: 4, KeyCol: s3inventory.ColumnAt(0), SizeCol: s3inventory.ColumnAt(1), StorageCol: s3inventory.ColumnAt(2),
	})
	defer r.Close()

	for i := range 3 {
		row, err := r.Next()
		if err != nil {
			t.Fatalf("Next(%d): %v", i, err)
		}
		_ = row
	}

	if got := r.Anomalies().BadSizes; got != 2 {
		t.Errorf("Anomalies().BadSizes = %d, want 2", got)
	}
}

// TestCSVReader_OmittedOptionalColumnsAreAbsent: a config naming only
// the key and size columns reads no storage class, access tier or
// delete marker, even when column 0 holds what would pass for one.
func TestCSVReader_OmittedOptionalColumnsAreAbsent(t *testing.T) {
	csvData := "true,k1,100\n" +
		"true,k2,200\n"
	r := mustCSVReader(t, bytes.NewReader([]byte(csvData)), s3inventory.CSVReaderConfig{
		NumCols: 3, KeyCol: s3inventory.ColumnAt(1), SizeCol: s3inventory.ColumnAt(2),
	})
	defer r.Close()

	var got []s3inventory.Row
	for {
		row, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		got = append(got, row)
	}
	want := []s3inventory.Row{{Key: "k1", Size: 100}, {Key: "k2", Size: 200}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("rows = %+v, want %+v", got, want)
	}
}

// TestCSVReader_RequiresKeyAndSizeColumns: a config without the key or
// size column is refused, by NewCSVReaderFromStream after closing the
// stream, rather than read from column 0.
func TestCSVReader_RequiresKeyAndSizeColumns(t *testing.T) {
	cases := map[string]s3inventory.CSVReaderConfig{
		"zero":    {},
		"no_key":  {NumCols: 2, SizeCol: s3inventory.ColumnAt(1)},
		"no_size": {NumCols: 3, KeyCol: s3inventory.ColumnAt(0), StorageCol: s3inventory.ColumnAt(2)},
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := s3inventory.NewCSVReader(bytes.NewReader([]byte("k,1\n")), cfg); !errors.Is(err, s3inventory.ErrCSVColumnUnset) {
				t.Errorf("NewCSVReader error = %v, want %v", err, s3inventory.ErrCSVColumnUnset)
			}
			stream := &closeCounter{Reader: bytes.NewReader([]byte("k,1\n"))}
			if _, err := s3inventory.NewCSVReaderFromStream(stream, cfg); !errors.Is(err, s3inventory.ErrCSVColumnUnset) {
				t.Errorf("NewCSVReaderFromStream error = %v, want %v", err, s3inventory.ErrCSVColumnUnset)
			}
			if stream.closes != 1 {
				t.Errorf("stream closed %d times, want 1", stream.closes)
			}
		})
	}
}

// TestCSVReader_RefusesColumnsPastTheSchema: a config must say how many
// columns a row has, and name none past them.
func TestCSVReader_RefusesColumnsPastTheSchema(t *testing.T) {
	key, size := s3inventory.ColumnAt(0), s3inventory.ColumnAt(1)
	for name, cfg := range map[string]s3inventory.CSVReaderConfig{
		"no count":  {KeyCol: key, SizeCol: size},
		"storage":   {NumCols: 2, KeyCol: key, SizeCol: size, StorageCol: s3inventory.ColumnAt(2)},
		"versionID": {NumCols: 2, KeyCol: key, SizeCol: size, VersionIDCol: s3inventory.ColumnAt(2)},
	} {
		if _, err := s3inventory.NewCSVReader(bytes.NewReader(nil), cfg); !errors.Is(err, s3inventory.ErrCSVColumnRange) {
			t.Errorf("%s: NewCSVReader error = %v, want %v", name, err, s3inventory.ErrCSVColumnRange)
		}
	}
}

// TestCSVReader_WrongColumnCountIsAnAnomaly: a row that is cut off, or
// has more or fewer columns than the schema, is counted and never read as
// a STANDARD object; empty columns, as S3 writes them, are fine.
func TestCSVReader_WrongColumnCountIsAnAnomaly(t *testing.T) {
	cfg := s3inventory.CSVReaderConfig{
		NumCols: 5, KeyCol: s3inventory.ColumnAt(1), SizeCol: s3inventory.ColumnAt(2), StorageCol: s3inventory.ColumnAt(3),
	}
	const good = `"b","ok","5","GLACIER",""` + "\n"
	for name, tc := range map[string]struct {
		data string
		bad  uint64
		rows int
	}{
		"complete":                     {good + good, 0, 2},
		"no newline at the end":        {good + `"b","k","5","GLACIER",""`, 0, 2},
		"unquoted":                     {"b,k,5,GLACIER,\n", 0, 1},
		"CRLF":                         {`"b","k","5","GLACIER",""` + "\r\n", 0, 1},
		"escaped quote":                {`"b","k","5","GLACIER","x""y"` + "\n" + good, 0, 2},
		"after the size":               {`"b","k","5"` + "\n" + good, 1, 1},
		"after the class":              {`"b","k","5","STANDARD_IA"` + "\n" + good, 1, 1},
		"unquoted, after the size":     {"b,k,5\n" + good, 1, 1},
		"unquoted, one too many":       {"b,k,5,GLACIER,,\n" + good, 1, 1},
		"one too many":                 {`"b","k","5","GLACIER","",""` + "\n" + good, 1, 1},
		"at the end, in the class":     {good + `"b","k","5","STANDARD`, 1, 1},
		"at the end, opening the last": {good + `"b","k","5","GLACIER","`, 1, 1},
		"at the end, in the last":      {good + `"b","k","5","GLACIER","x` + "\n", 1, 1},
	} {
		t.Run(name, func(t *testing.T) {
			r := mustCSVReader(t, strings.NewReader(tc.data), cfg)
			rows := readAllRows(t, r)
			if len(rows) != tc.rows {
				t.Errorf("rows = %+v, want %d", rows, tc.rows)
			}
			for _, row := range rows {
				if row.StorageClass != "GLACIER" {
					t.Errorf("row %+v, want GLACIER", row)
				}
			}
			if a := r.Anomalies(); a != (s3inventory.Anomalies{ColumnCounts: tc.bad}) {
				t.Errorf("anomalies = %s, want %d wrong column counts", a, tc.bad)
			}
		})
	}
}

func TestColumnAt(t *testing.T) {
	for _, i := range []int{-2, -1, 0, 1, 7} {
		want := max(i, -1)
		if got := s3inventory.ColumnAt(i).Index(); got != want {
			t.Errorf("ColumnAt(%d).Index() = %d, want %d", i, got, want)
		}
	}
	if got := (s3inventory.Column{}).Index(); got != -1 {
		t.Errorf("zero Column's Index() = %d, want -1", got)
	}
}

// mustCSVReader is NewCSVReader for a config known to be valid.
func mustCSVReader(tb testing.TB, r io.Reader, cfg s3inventory.CSVReaderConfig) *s3inventory.CSVReader {
	tb.Helper()
	reader, err := s3inventory.NewCSVReader(r, cfg)
	if err != nil {
		tb.Fatalf("NewCSVReader: %v", err)
	}

	return reader
}

// S3InventoryRecord represents a row in an S3 inventory Parquet file.
type S3InventoryRecord struct {
	Key          string `parquet:"key"`
	StorageClass string `parquet:"storage_class,optional"`
	Size         int64  `parquet:"size"`
}

var s3InventoryRecordColumns = s3inventory.ParquetReaderConfig{
	KeyCol: s3inventory.ColumnAt(0), StorageCol: s3inventory.ColumnAt(1), SizeCol: s3inventory.ColumnAt(2),
}

func TestParquetInventoryReader(t *testing.T) {
	dir := t.TempDir()
	parquetPath := filepath.Join(dir, "test.parquet")

	// Create test Parquet file
	rows := []S3InventoryRecord{
		{Key: testKeyABC, Size: 100, StorageClass: storageStandard},
		{Key: testKeyDE, Size: 200, StorageClass: "GLACIER"},
		{Key: "f/g/h.txt", Size: 300, StorageClass: "STANDARD_IA"},
	}

	if err := parquet.WriteFile(parquetPath, rows); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	// Read with parquet inventory reader
	f, err := os.Open(parquetPath)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat failed: %v", err)
	}

	reader, err := s3inventory.NewParquetReader(f, info.Size(), s3InventoryRecordColumns)
	if err != nil {
		t.Fatalf("NewParquetReader failed: %v", err)
	}
	defer reader.Close()

	// Verify rows
	for i, expected := range rows {
		row, err := reader.Next()
		if err != nil {
			t.Fatalf("Next(%d) failed: %v", i, err)
		}
		if row.Key != expected.Key {
			t.Errorf("row %d: Key = %q, want %q", i, row.Key, expected.Key)
		}
		if row.Size != uint64(expected.Size) {
			t.Errorf("row %d: Size = %d, want %d", i, row.Size, expected.Size)
		}
		if row.StorageClass != expected.StorageClass {
			t.Errorf("row %d: StorageClass = %q, want %q", i, row.StorageClass, expected.StorageClass)
		}
	}

	_, err = reader.Next()
	if !errors.Is(err, io.EOF) {
		t.Errorf("expected EOF, got %v", err)
	}
}

func TestParquetInventoryReaderFromStream(t *testing.T) {
	dir := t.TempDir()
	parquetPath := filepath.Join(dir, "test.parquet")

	// Create test Parquet file
	rows := []S3InventoryRecord{
		{Key: "file1.txt", Size: 100, StorageClass: storageStandard},
		{Key: "file2.txt", Size: 200, StorageClass: "GLACIER"},
	}

	if err := parquet.WriteFile(parquetPath, rows); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	// Read file content
	content, err := os.ReadFile(parquetPath)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}

	// Create reader from stream
	reader, err := s3inventory.NewParquetReaderFromStream(
		io.NopCloser(bytes.NewReader(content)),
		int64(len(content)),
		t.TempDir(),
	)
	if err != nil {
		t.Fatalf("NewParquetReaderFromStream failed: %v", err)
	}
	defer reader.Close()

	// Verify first row
	row, err := reader.Next()
	if err != nil {
		t.Fatalf("Next failed: %v", err)
	}
	if row.Key != "file1.txt" || row.Size != 100 {
		t.Errorf("got %+v, want {Key:file1.txt Size:100}", row)
	}

	// Verify second row
	row, err = reader.Next()
	if err != nil {
		t.Fatalf("Next failed: %v", err)
	}
	if row.Key != "file2.txt" || row.Size != 200 {
		t.Errorf("got %+v, want {Key:file2.txt Size:200}", row)
	}

	_, err = reader.Next()
	if !errors.Is(err, io.EOF) {
		t.Errorf("expected EOF, got %v", err)
	}
}

func TestCSVAndParquetEquivalence(t *testing.T) {
	dir := t.TempDir()

	// Create test data
	testRows := []struct {
		Key          string
		StorageClass string
		Size         uint64
	}{
		{Key: "data/file1.txt", Size: 100, StorageClass: storageStandard},
		{Key: "data/file2.txt", Size: 200, StorageClass: "GLACIER"},
		{Key: "data/subfolder/file3.txt", Size: 300, StorageClass: "STANDARD_IA"},
		{Key: "archive/old.zip", Size: 1000, StorageClass: "DEEP_ARCHIVE"},
	}

	// Create CSV file
	csvPath := filepath.Join(dir, "s3inventory.csv")
	var csvBuf bytes.Buffer
	for _, r := range testRows {
		fmt.Fprintf(&csvBuf, "%s,%d,%s,\n", r.Key, r.Size, r.StorageClass)
	}
	if err := os.WriteFile(csvPath, csvBuf.Bytes(), 0o600); err != nil {
		t.Fatalf("WriteFile CSV failed: %v", err)
	}

	// Create Parquet file
	parquetPath := filepath.Join(dir, "s3inventory.parquet")
	parquetRows := make([]S3InventoryRecord, len(testRows))
	for i, r := range testRows {
		parquetRows[i] = S3InventoryRecord{
			Key:          r.Key,
			Size:         int64(r.Size),
			StorageClass: r.StorageClass,
		}
	}
	if err := parquet.WriteFile(parquetPath, parquetRows); err != nil {
		t.Fatalf("WriteFile Parquet failed: %v", err)
	}

	// Read CSV
	csvReader := mustCSVReader(t,
		bytes.NewReader(csvBuf.Bytes()),
		s3inventory.CSVReaderConfig{NumCols: 4, KeyCol: s3inventory.ColumnAt(0), SizeCol: s3inventory.ColumnAt(1), StorageCol: s3inventory.ColumnAt(2)},
	)
	defer csvReader.Close()

	// Read Parquet
	f, _ := os.Open(parquetPath)
	defer f.Close()
	info, _ := f.Stat()
	parquetReader, err := s3inventory.NewParquetReader(f, info.Size(), s3InventoryRecordColumns)
	if err != nil {
		t.Fatalf("NewParquetReader failed: %v", err)
	}
	defer parquetReader.Close()

	// Compare outputs
	for i := range testRows {
		csvRow, csvErr := csvReader.Next()
		parquetRow, parquetErr := parquetReader.Next()

		if !errors.Is(csvErr, parquetErr) {
			t.Errorf("row %d: CSV err=%v, Parquet err=%v", i, csvErr, parquetErr)

			continue
		}
		if csvErr != nil {
			continue
		}

		if csvRow.Key != parquetRow.Key {
			t.Errorf("row %d: Key mismatch: CSV=%q, Parquet=%q", i, csvRow.Key, parquetRow.Key)
		}
		if csvRow.Size != parquetRow.Size {
			t.Errorf("row %d: Size mismatch: CSV=%d, Parquet=%d", i, csvRow.Size, parquetRow.Size)
		}
		if csvRow.StorageClass != parquetRow.StorageClass {
			t.Errorf("row %d: StorageClass mismatch: CSV=%q, Parquet=%q", i, csvRow.StorageClass, parquetRow.StorageClass)
		}
	}
}

func TestParquetInventoryReader_EmptyFile(t *testing.T) {
	dir := t.TempDir()
	parquetPath := filepath.Join(dir, "empty.parquet")

	// Create empty Parquet file
	rows := []S3InventoryRecord{}
	if err := parquet.WriteFile(parquetPath, rows); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	f, _ := os.Open(parquetPath)
	defer f.Close()
	info, _ := f.Stat()

	reader, err := s3inventory.NewParquetReader(f, info.Size(), s3InventoryRecordColumns)
	if err != nil {
		t.Fatalf("NewParquetReader failed: %v", err)
	}
	defer reader.Close()

	_, err = reader.Next()
	if !errors.Is(err, io.EOF) {
		t.Errorf("expected EOF for empty file, got %v", err)
	}
}

func TestParquetInventoryReader_LargeRowGroups(t *testing.T) {
	dir := t.TempDir()
	parquetPath := filepath.Join(dir, "large.parquet")

	// Create many rows to test row group handling
	numRows := 5000
	rows := make([]S3InventoryRecord, numRows)
	for i := range numRows {
		rows[i] = S3InventoryRecord{
			Key:          "file" + string(rune('0'+i%10)) + ".txt",
			Size:         int64(i * 100),
			StorageClass: storageStandard,
		}
	}

	if err := parquet.WriteFile(parquetPath, rows); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	f, _ := os.Open(parquetPath)
	defer f.Close()
	info, _ := f.Stat()

	reader, err := s3inventory.NewParquetReader(f, info.Size(), s3InventoryRecordColumns)
	if err != nil {
		t.Fatalf("NewParquetReader failed: %v", err)
	}
	defer reader.Close()

	// Count rows
	count := 0
	for {
		_, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next failed at row %d: %v", count, err)
		}
		count++
	}

	if count != numRows {
		t.Errorf("got %d rows, want %d", count, numRows)
	}
}

// S3PascalCaseRecord mirrors what AWS S3 Inventory actually publishes
// for Parquet exports: PascalCase column names that match the CSV
// FileSchema convention, not the snake_case our older test record used.
// Regression coverage for the silent-drop bug that left StorageClass
// and IntelligentTieringAccessTier at -1 whenever the producer's
// column naming didn't match the hardcoded lowercase strings.
type S3PascalCaseRecord struct {
	Key                          string `parquet:"Key"`
	StorageClass                 string `parquet:"StorageClass,optional"`
	IntelligentTieringAccessTier string `parquet:"IntelligentTieringAccessTier,optional"`
	Size                         int64  `parquet:"Size"`
}

func TestParquetInventoryReader_DetectsPascalCaseColumns(t *testing.T) {
	dir := t.TempDir()
	parquetPath := filepath.Join(dir, "pascal.parquet")
	rows := []S3PascalCaseRecord{
		{Key: testKeyABC, Size: 100, StorageClass: storageStandard, IntelligentTieringAccessTier: "FREQUENT"},
		{Key: testKeyDE, Size: 200, StorageClass: "INTELLIGENT_TIERING", IntelligentTieringAccessTier: "INFREQUENT"},
	}
	if err := parquet.WriteFile(parquetPath, rows); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	f, err := os.Open(parquetPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}

	reader, err := s3inventory.NewParquetReaderFromReaderAt(f, info.Size())
	if err != nil {
		t.Fatalf("NewParquetReaderFromReaderAt: %v", err)
	}
	defer reader.Close()

	got := make([]s3inventory.Row, 0, len(rows))
	for {
		row, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		got = append(got, row)
	}
	if len(got) != len(rows) {
		t.Fatalf("len(rows) = %d, want %d", len(got), len(rows))
	}
	for i, want := range rows {
		if got[i].Key != want.Key {
			t.Errorf("row %d Key = %q, want %q", i, got[i].Key, want.Key)
		}
		if got[i].StorageClass != want.StorageClass {
			t.Errorf("row %d StorageClass = %q, want %q (silent drop regression)", i, got[i].StorageClass, want.StorageClass)
		}
		if got[i].AccessTier != want.IntelligentTieringAccessTier {
			t.Errorf("row %d AccessTier = %q, want %q (silent drop regression)", i, got[i].AccessTier, want.IntelligentTieringAccessTier)
		}
	}
}

// S3MixedCaseRecord checks a worst-case producer that mixes naming
// styles in a single schema. The canonicaliser should still find every
// column.
type S3MixedCaseRecord struct {
	Key          string `parquet:"key"`
	StorageClass string `parquet:"storage_class,optional"`
	Size         int64  `parquet:"SIZE"`
}

func TestParquetInventoryReader_DetectsMixedCaseColumns(t *testing.T) {
	dir := t.TempDir()
	parquetPath := filepath.Join(dir, "mixed.parquet")
	rows := []S3MixedCaseRecord{
		{Key: testKeyABC, Size: 100, StorageClass: storageStandard},
	}
	if err := parquet.WriteFile(parquetPath, rows); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	f, err := os.Open(parquetPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()
	info, _ := f.Stat()
	reader, err := s3inventory.NewParquetReaderFromReaderAt(f, info.Size())
	if err != nil {
		t.Fatalf("NewParquetReaderFromReaderAt: %v", err)
	}
	defer reader.Close()

	row, err := reader.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if row.Key != testKeyABC || row.Size != 100 || row.StorageClass != storageStandard {
		t.Errorf("row = %+v, want Key=%s Size=100 StorageClass=STANDARD", row, testKeyABC)
	}
}

// Benchmark functions.
//
// Both readers are exercised against benchutil-generated S3-realistic
// keys (mixed-depth date-partitioned paths, prefix cardinality close
// to the production target) at a size grid set by
// benchutil.BenchmarkSizes(). The previous toy fixture
// (`data/folderN/subfolder/fileN.txt` × 10K rows, 100-cardinality
// prefix segment) under-represented prefix work and gave misleading
// throughput numbers.

func benchInventoryRows(n int) []benchutil.FakeObject {
	gen := benchutil.NewGenerator(benchutil.S3RealisticConfig(n))
	return gen.Generate()
}

func tierName(tm *tiers.Mapping, id tiers.ID) string {
	if info, ok := tm.ByID(id); ok {
		return info.Name
	}
	return "STANDARD"
}

func benchCSVPayload(tm *tiers.Mapping, objs []benchutil.FakeObject) []byte {
	var buf bytes.Buffer
	for _, o := range objs {
		fmt.Fprintf(&buf, "%s,%d,%s,\n", o.Key, o.Size, tierName(tm, o.TierID))
	}
	return buf.Bytes()
}

// benchQuotedCSVPayload writes the rows as S3 Inventory does: every
// field quoted, the bucket first.
func benchQuotedCSVPayload(tm *tiers.Mapping, objs []benchutil.FakeObject) []byte {
	var buf bytes.Buffer
	for _, o := range objs {
		fmt.Fprintf(&buf, "\"bucket\",\"%s\",\"%d\",\"%s\",\"\"\n", o.Key, o.Size, tierName(tm, o.TierID))
	}
	return buf.Bytes()
}

func BenchmarkCSVInventoryReader(b *testing.B) {
	tm := tiers.NewMapping()
	for _, n := range benchutil.BenchmarkSizes() {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			benchCSVReader(b, benchCSVPayload(tm, benchInventoryRows(n)), n, s3inventory.CSVReaderConfig{
				NumCols: 4, KeyCol: s3inventory.ColumnAt(0), SizeCol: s3inventory.ColumnAt(1), StorageCol: s3inventory.ColumnAt(2), AccessTierCol: s3inventory.ColumnAt(3),
			})
		})
		b.Run(fmt.Sprintf("n=%d/quoted", n), func(b *testing.B) {
			benchCSVReader(b, benchQuotedCSVPayload(tm, benchInventoryRows(n)), n, s3inventory.CSVReaderConfig{
				NumCols: 5, KeyCol: s3inventory.ColumnAt(1), SizeCol: s3inventory.ColumnAt(2), StorageCol: s3inventory.ColumnAt(3), AccessTierCol: s3inventory.ColumnAt(4),
			})
		})
	}
}

func benchCSVReader(b *testing.B, csvData []byte, n int, cfg s3inventory.CSVReaderConfig) {
	b.Helper()
	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		reader := mustCSVReader(b, bytes.NewReader(csvData), cfg)
		count := 0
		for {
			_, err := reader.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
			count++
		}
		reader.Close()
		if count != n {
			b.Fatalf("got %d rows, want %d", count, n)
		}
	}
}

func BenchmarkParquetInventoryReader(b *testing.B) {
	tm := tiers.NewMapping()
	for _, n := range benchutil.BenchmarkSizes() {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			dir := b.TempDir()
			parquetPath := filepath.Join(dir, "bench.parquet")

			objs := benchInventoryRows(n)
			rows := make([]S3InventoryRecord, n)
			for i, o := range objs {
				rows[i] = S3InventoryRecord{
					Key:          o.Key,
					Size:         int64(o.Size),
					StorageClass: tierName(tm, o.TierID),
				}
			}
			if err := parquet.WriteFile(parquetPath, rows); err != nil {
				b.Fatalf("WriteFile: %v", err)
			}
			content, err := os.ReadFile(parquetPath)
			if err != nil {
				b.Fatalf("ReadFile: %v", err)
			}

			b.ResetTimer()
			b.ReportAllocs()
			for range b.N {
				reader, err := s3inventory.NewParquetReaderFromStream(
					io.NopCloser(bytes.NewReader(content)),
					int64(len(content)),
					b.TempDir(),
				)
				if err != nil {
					b.Fatal(err)
				}
				count := 0
				for {
					_, err := reader.Next()
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						b.Fatal(err)
					}
					count++
				}
				reader.Close()
				if count != n {
					b.Fatalf("got %d rows, want %d", count, n)
				}
			}
		})
	}
}
