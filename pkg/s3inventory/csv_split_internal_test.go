package s3inventory

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// readAll returns a deep copy of every record read returns (the
// CSVReader's fields view its buffer until the next call), and whether
// reading stopped on an error other than io.EOF.
func readAll(read func() ([]string, error)) ([][]string, bool) {
	var out [][]string
	for {
		rec, err := read()
		if errors.Is(err, io.EOF) {
			return out, false
		}
		if err != nil {
			return out, true
		}
		rec = slices.Clone(rec)
		for i := range rec {
			rec[i] = strings.Clone(rec[i])
		}
		out = append(out, rec)
	}
}

// lineBufferSizes are a buffer small enough to force the long-line
// handoff to encoding/csv, and the real one.
var lineBufferSizes = []int{16, csvLineBuffer}

// cutOff reports whether data ends inside a quoted field, by reading it
// with one more line: that is one more record unless a field takes it in.
func cutOff(data []byte) bool {
	records := func(data []byte) int {
		recs, _ := readAll(newFallbackCSV(bytes.NewReader(data)).Read)

		return len(recs)
	}

	return records(append(slices.Clone(data), "\nz"...)) == records(data)
}

// checkRecordsMatch: the CSVReader returns exactly encoding/csv's
// records (and fails exactly when it does), whether lines are split in
// place or handed to encoding/csv, at every line buffer size. Lines
// split in place keep only their first maxFields fields, so records
// are compared up to that many, and their field counts, 0 for one that
// is cut off.
func checkRecordsMatch(t *testing.T, data []byte) {
	t.Helper()
	want, wantErr := readAll(newFallbackCSV(bytes.NewReader(data)).Read)
	wantCounts := make([]int, 0, len(want))
	for i, rec := range want {
		if i == len(want)-1 && cutOff(data) {
			rec = nil
		}
		wantCounts = append(wantCounts, len(rec))
	}
	for _, size := range lineBufferSizes {
		for _, maxFields := range []int{1, 3, math.MaxInt} {
			r := &CSVReader{lines: bufio.NewReaderSize(bytes.NewReader(data), size), maxFields: maxFields}
			var counts []int
			got, gotErr := readAll(func() ([]string, error) {
				rec, err := r.record()
				if err == nil {
					counts = append(counts, r.numFields)
				}

				return rec, err
			})
			kept := func(rec []string) []string { return rec[:min(len(rec), maxFields)] }
			same := func(g, w []string) bool { return slices.Equal(kept(g), kept(w)) }
			if gotErr != wantErr || !slices.EqualFunc(got, want, same) {
				t.Fatalf("buffer %d, %d fields, input %q:\n got %q (error %v)\nwant %q (error %v)",
					size, maxFields, data, got, gotErr, want, wantErr)
			}
			if !slices.Equal(counts, wantCounts) {
				t.Fatalf("buffer %d, %d fields, input %q: field counts %v, want %v", size, maxFields, data, counts, wantCounts)
			}
		}
	}
}

func TestCSVRecordsMatchEncodingCSV(t *testing.T) {
	for _, in := range []string{
		"",
		"\n\n",
		"a,b,c\n",
		`"bucket","key%2Fx","12","STANDARD",""` + "\r\n" + `"b","k2","3","GLACIER","x"` + "\n",
		"a,b,\n,,\n",
		",,,\n",
		`"","",""` + "\n",
		`a,,"",b,` + "\n",
		`"a",` + "\n",
		`a,"b",c,"d"` + "\n" + `"a",b,"c",d` + "\n",
		"no newline at end",
		"cr at end\r",
		"inner\rcr,x\n",
		`"a""b",c` + "\n",
		`"a"b,c` + "\n",
		`a"b,c` + "\n",
		`a,b"c` + "\n",
		`a,b,"` + "\n",
		`"a,b",c` + "\n",
		`"multi` + "\n" + `line",x` + "\nnext,row\n",
		`"unterminated` + "\n",
		" \"lead space\",x\n",
		"a,\"\"\n",
		"plain,then\n\"q\",\"r\"\nx\"y,z\nafter,fallback\n",
		"averyveryverylonglinethatexceedsthesmallbuffer,with,fields\nshort,line\n",
		// Past the third field: trailing columns, then a quoted comma,
		// an escaped quote, a stray quote and a field running over the
		// line end, each after fields that split in place.
		"b,k,1,S,t1,t2,t3,t4\nb,k,2,S\n",
		`"b","k","1","S","x,y",z` + "\n" + `"b","k2","2","S"` + "\n",
		`"b","k","1","S","x""y"` + "\nb,k2,2,S\n",
		`b,k,1,S,a"b` + "\nb,k2,2,S\n",
		`b,k,1,S,"open` + "\n" + `still",x` + "\nb,k2,2,S\n",
	} {
		checkRecordsMatch(t, []byte(in))
	}
}

// A line split in place keeps only its first maxFields fields, but the
// rest must still be plain or wholly quoted for it to end the record.
func TestSplitPlainCSVKeepsMaxFields(t *testing.T) {
	for _, c := range []struct {
		line string
		want []string
		n    int
		ok   bool
	}{
		{"b,k,1,S,t1,t2", []string{"b", "k", "1"}, 6, true},
		{`"b","k","1","S","t1"`, []string{"b", "k", "1"}, 5, true},
		{`"b",k,"1",S,"t1",t2`, []string{"b", "k", "1"}, 6, true},
		{"b,k", []string{"b", "k"}, 2, true},
		{"b,k,1", []string{"b", "k", "1"}, 3, true},
		{`"b","k",`, []string{"b", "k", ""}, 3, true},
		{`b,k,1,S,"x,y",z`, []string{"b", "k", "1"}, 6, true},
		{`b,k,1,S,"x""y"`, nil, 0, false},
		{`b,k,1,S,x"y`, nil, 0, false},
		{`b,k,1,S,"open`, nil, 0, false},
	} {
		got, ok := splitPlainCSV([]byte(c.line), nil, 3)
		if ok != c.ok || got.n != c.n || !slices.Equal(got.kept, c.want) {
			t.Errorf("splitPlainCSV(%q, 3) = %q, %d, %v; want %q, %d, %v", c.line, got.kept, got.n, ok, c.want, c.n, c.ok)
		}
	}
}

func FuzzCSVRecordsMatchEncodingCSV(f *testing.F) {
	for _, s := range []string{"a,b\n", `"a","b"` + "\r\n", `"a""b"` + "\n", "x\"y\n", "\"m\nl\",z\n", `a,b,c,"d` + "\ne\",f\n"} {
		f.Add([]byte(s))
	}
	f.Fuzz(checkRecordsMatch)
}

// rowConfigs are a current-version layout and a versioned one whose
// delete-marker and access-tier columns sit around the others.
var rowConfigs = []CSVReaderConfig{
	{NumCols: 4, KeyCol: ColumnAt(1), SizeCol: ColumnAt(2), StorageCol: ColumnAt(3)},
	{NumCols: 4, KeyCol: ColumnAt(0), SizeCol: ColumnAt(1), AccessTierCol: ColumnAt(3), DeleteMarkerCol: ColumnAt(2)},
}

// referenceRows reads data as the CSVReader did before it split lines
// in place: encoding/csv records, url.QueryUnescape keys, and
// strconv.ParseUint sizes. It reports whether reading stopped on an
// error.
func referenceRows(data []byte, cfg CSVReaderConfig) ([]Row, Anomalies, bool) {
	recs, failed := readAll(newFallbackCSV(bytes.NewReader(data)).Read)
	var rows []Row
	var a Anomalies
	field := func(rec []string, col int) string {
		if col >= 0 {
			return rec[col]
		}

		return ""
	}
	for i, rec := range recs {
		if len(rec) != cfg.NumCols || (i == len(recs)-1 && cutOff(data)) {
			a.ColumnCounts++

			continue
		}
		if strings.EqualFold(strings.TrimSpace(field(rec, cfg.DeleteMarkerCol.Index())), "true") {
			continue
		}
		key, err := url.QueryUnescape(rec[cfg.KeyCol.Index()])
		if err != nil {
			a.UndecodableKeys++
			key = rec[cfg.KeyCol.Index()]
		}
		if key == "" {
			a.MissingKeys++

			continue
		}
		size, err := strconv.ParseUint(strings.TrimSpace(rec[cfg.SizeCol.Index()]), 10, 64)
		if err != nil {
			a.BadSizes++
			size = 0
		}
		rows = append(rows, Row{
			Key:          strings.Clone(key),
			Size:         size,
			StorageClass: field(rec, cfg.StorageCol.Index()),
			AccessTier:   field(rec, cfg.AccessTierCol.Index()),
		})
	}

	return rows, a, failed
}

// checkRowsMatch: Next returns referenceRows' rows and anomalies for
// each layout at each line buffer size.
func checkRowsMatch(t *testing.T, data []byte) {
	t.Helper()
	for _, cfg := range rowConfigs {
		want, wantAnomalies, wantErr := referenceRows(data, cfg)
		for _, size := range lineBufferSizes {
			r := newCSVReader(bufio.NewReaderSize(bytes.NewReader(data), size), cfg)
			var got []Row
			gotErr := false
			for {
				row, err := r.Next()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					gotErr = true

					break
				}
				row.Key = strings.Clone(row.Key)
				row.StorageClass = strings.Clone(row.StorageClass)
				row.AccessTier = strings.Clone(row.AccessTier)
				got = append(got, row)
			}
			if gotErr != wantErr || !slices.Equal(got, want) || r.Anomalies() != wantAnomalies {
				t.Fatalf("config %+v, buffer %d, input %q:\n got %+v %+v (error %v)\nwant %+v %+v (error %v)",
					cfg, size, data, got, r.Anomalies(), gotErr, want, wantAnomalies, wantErr)
			}
		}
	}
}

// rowCases cover the fields Next reads: keys URL encoded, quoted, with
// commas, escaped quotes or newlines; empty, padded, overlong and
// malformed sizes; delete markers; and rows cut off or with too few or
// too many columns.
var rowCases = []string{
	`"b","a%2Cb+c%2Fd","12","STANDARD"` + "\n",
	`"b","a,b/c","1","STANDARD"` + "\n",
	`"b","a""b","1","S"` + "\n",
	`"b","multi` + "\n" + `line","1","S"` + "\n" + `"b","k2","2","S"` + "\n",
	"b,bad%zz,5,S\nb,%E2%9C%93/x,6,GLACIER\nb,+lead+,7,S\n",
	"b,,1,S\nb,k,,S\n,,,\n\"\",\"\",\"\",\"\"\nb,k,1,\n",
	"b, 12 ,S,\nb,0012,S,\nb,9999999999999999999,S,\nb,18446744073709551615,S,\nb,18446744073709551616,S,\n",
	"b,+5,S,\nb,-1,S,\nb,1_000,S,\nb,0x10,S,\nb,1e3,S,\nb,٣,S,\n",
	"b\nb,k\nb,k,1\n",
	`b,k,1,S` + "\n" + `"b","k2","2","S`,
	`b,k,1,"`,
	"k,5,false,FREQUENT\nk,5,true\n",
	"k,5,true,X\nk,5,TRUE ,X\nk,5,false,FREQUENT\nk,5\n",
	"b,k,1,S,t1,t2,t3,t4\n",
	`"b","k","1","S","x,y","x""y"` + "\n" + `b,k2,2,S,"open` + "\n" + `still",x` + "\nb,k3,3,S\n",
}

func TestCSVRowsMatchReference(t *testing.T) {
	for _, in := range rowCases {
		checkRowsMatch(t, []byte(in))
	}
}

func FuzzCSVRowsMatchReference(f *testing.F) {
	for _, in := range rowCases {
		f.Add([]byte(in))
	}
	f.Fuzz(checkRowsMatch)
}

func TestParseDigitsMatchesParseUint(t *testing.T) {
	for _, s := range []string{
		"", "0", "7", "0012", "1024", "9999999999999999999", "10000000000000000000",
		"18446744073709551615", "18446744073709551616", " 1", "1 ", "+1", "-1", "1_0", "0x1", "1.0", "a", "٣",
	} {
		checkParseDigits(t, s)
	}
}

func FuzzParseDigitsMatchesParseUint(f *testing.F) {
	for _, s := range []string{"", "0", "123", "9999999999999999999", "18446744073709551616", "1a"} {
		f.Add(s)
	}
	f.Fuzz(checkParseDigits)
}

// checkParseDigits: parseDigits returns what strconv.ParseUint does for
// every string of 1 to 19 ASCII digits, and declines every other.
func checkParseDigits(t *testing.T, s string) {
	t.Helper()
	got, ok := parseDigits(s)
	digits := s != "" && len(s) <= maxSafeDigits && strings.Trim(s, "0123456789") == ""
	if ok != digits {
		t.Fatalf("parseDigits(%q) ok = %v, want %v", s, ok, digits)
	}
	if !ok {
		return
	}
	if want, err := strconv.ParseUint(s, 10, 64); err != nil || got != want {
		t.Fatalf("parseDigits(%q) = %d, ParseUint = %d, %v", s, got, want, err)
	}
}
