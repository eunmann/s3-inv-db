package extsort

import (
	"fmt"

	"github.com/eunmann/s3-inv-db/pkg/s3fetch"
	"github.com/eunmann/s3-inv-db/pkg/s3inventory"
)

// openParquetColumns reads a Parquet file's footer and requests the
// first of the columns a build reads.
func openParquetColumns(ranges *s3fetch.RangeReader) (*s3inventory.ParquetReader, error) {
	reader, err := s3inventory.NewParquetReaderFromReaderAt(ranges, ranges.Size())
	if err != nil {
		return nil, fmt.Errorf("open inventory reader: %w", err)
	}
	chunks := reader.ColumnChunks()
	groups := make([][]s3fetch.Span, len(chunks))
	for i, group := range chunks {
		groups[i] = make([]s3fetch.Span, len(group))
		for j, c := range group {
			groups[i][j] = s3fetch.Span(c)
		}
	}
	if err := ranges.SetSpans(groups); err != nil {
		return nil, fmt.Errorf("column chunks: %w", err)
	}

	return reader, nil
}
