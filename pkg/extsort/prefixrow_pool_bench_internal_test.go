package extsort

import (
	"errors"
	"fmt"
	"io"
	"testing"
)

// serializeRunBody returns n run records in sorted order.
func serializeRunBody(n int) []byte {
	rows := make([]PrefixRow, n)
	for i := range rows {
		rows[i] = PrefixRow{
			Prefix:     fmt.Sprintf("tenant-%05d/year=2024/month=%02d/file.parquet", i/12, (i%12)+1),
			Depth:      3,
			Count:      uint64(i),
			TotalBytes: uint64(i * 4096),
		}
	}
	var out []byte
	prev := ""
	for i := range rows {
		out = encodeRunRecord(out, prev, &rows[i])
		prev = rows[i].Prefix
	}

	return out
}

// BenchmarkReadPrefixRowReused decodes a memory run's records into a
// caller-owned PrefixRow.
func BenchmarkReadPrefixRowReused(b *testing.B) {
	const N = 10_000
	body := serializeRunBody(N)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		run := &memRun{chunks: [][]byte{body}, count: N}
		row := &PrefixRow{}
		for {
			_, err := run.readNext(row)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}
