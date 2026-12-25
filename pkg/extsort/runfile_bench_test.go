package extsort_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/extsort"
)

// makePrefixRows returns N rows with realistic tier sparsity — only
// Standard populated, matching a typical S3 bucket. Most of the on-disk
// tier columns are zero.
func makePrefixRows(n int) []*extsort.PrefixRow {
	rows := make([]*extsort.PrefixRow, n)
	for i := range rows {
		r := &extsort.PrefixRow{
			Prefix:     fmt.Sprintf("tenant-%05d/year=2024/month=%02d/object-%08d.parquet", i%1000, (i%12)+1, i),
			Depth:      4,
			Count:      uint64(i + 1),
			TotalBytes: uint64((i + 1) * 4096),
		}
		rows[i] = r
	}

	return rows
}

// BenchmarkRunFileWrite measures writing a run file.
func BenchmarkRunFileWrite(b *testing.B) {
	const N = 50_000
	rows := makePrefixRows(N)

	b.ReportAllocs()
	b.ResetTimer()
	var totalBytes int64
	for i := range b.N {
		path := filepath.Join(b.TempDir(), fmt.Sprintf("run_%d.run", i))
		w, err := extsort.NewRunWriter(path, extsort.DefaultRunBufferSize)
		if err != nil {
			b.Fatal(err)
		}
		if err := w.WriteAll(rows); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		st, _ := os.Stat(path)
		totalBytes += st.Size()
	}
	b.ReportMetric(float64(totalBytes)/float64(b.N), "bytes/file")
	b.ReportMetric(float64(totalBytes)/float64(b.N*N), "bytes/row")
}

// BenchmarkRunFileRead measures reading one, opening it included.
func BenchmarkRunFileRead(b *testing.B) {
	const N = 50_000
	rows := makePrefixRows(N)
	path := filepath.Join(b.TempDir(), "bench.run")
	w, err := extsort.NewRunWriter(path, extsort.DefaultRunBufferSize)
	if err != nil {
		b.Fatal(err)
	}
	if err := w.WriteAll(rows); err != nil {
		b.Fatal(err)
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		r, err := extsort.OpenRunFile(path, 4*1024*1024)
		if err != nil {
			b.Fatal(err)
		}
		var row extsort.PrefixRow
		for {
			if err := r.ReadInto(&row); err != nil {
				break
			}
		}
		r.Close()
	}
}
