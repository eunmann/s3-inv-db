package extsort_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// readAllRows reads every remaining row of reader, copying each.
func readAllRows(t *testing.T, reader *extsort.RunReader) []extsort.PrefixRow {
	t.Helper()
	var rows []extsort.PrefixRow
	for {
		var row extsort.PrefixRow
		err := reader.ReadInto(&row)
		if errors.Is(err, io.EOF) {
			return rows
		}
		if err != nil {
			t.Fatalf("read row %d: %v", len(rows), err)
		}
		rows = append(rows, row)
	}
}

func TestRunFile(t *testing.T) {
	t.Run("write and read", func(t *testing.T) {
		tmpDir := t.TempDir()
		path := filepath.Join(tmpDir, "test.run")

		// Create test rows
		rows := []*extsort.PrefixRow{
			{Prefix: "", Depth: 0},
			{Prefix: "data/", Depth: 1, Count: 5, TotalBytes: 500},
			{Prefix: "data/2024/", Depth: 2, Count: 3, TotalBytes: 300},
		}
		rows[0].AddTier(tiers.Standard, 7, 700)
		rows[0].AddTier(tiers.GlacierFR, 3, 300)

		// Write
		writer, err := extsort.NewRunWriter(path, 0)
		if err != nil {
			t.Fatalf("create writer: %v", err)
		}
		for _, row := range rows {
			if err := writer.Write(row); err != nil {
				t.Fatalf("write row: %v", err)
			}
		}
		if err := writer.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		// Read
		reader, err := extsort.OpenRunFile(path, 0)
		if err != nil {
			t.Fatalf("open reader: %v", err)
		}
		defer reader.Close()

		if reader.Count() != 3 {
			t.Errorf("expected count 3, got %d", reader.Count())
		}

		got := readAllRows(t, reader)
		if len(got) != len(rows) {
			t.Fatalf("read %d rows, want %d", len(got), len(rows))
		}
		for i, row := range got {
			if row.Prefix != rows[i].Prefix {
				t.Errorf("row %d: expected prefix %q, got %q", i, rows[i].Prefix, row.Prefix)
			}
			if row.Count != rows[i].Count {
				t.Errorf("row %d: expected count %d, got %d", i, rows[i].Count, row.Count)
			}
			if row.TotalBytes != rows[i].TotalBytes {
				t.Errorf("row %d: expected bytes %d, got %d", i, rows[i].TotalBytes, row.TotalBytes)
			}
			if row.Depth != rows[i].Depth {
				t.Errorf("row %d: expected depth %d, got %d", i, rows[i].Depth, row.Depth)
			}
		}

		if count, _ := got[0].Tier(tiers.Standard); count != 7 {
			t.Errorf("expected 7 Standard tier count, got %d", count)
		}
		if _, size := got[0].Tier(tiers.GlacierFR); size != 300 {
			t.Errorf("expected 300 GlacierFR bytes, got %d", size)
		}

		var row extsort.PrefixRow
		if err := reader.ReadInto(&row); !errors.Is(err, io.EOF) {
			t.Errorf("expected EOF after the last row, got %v", err)
		}
	})

	t.Run("sorted write", func(t *testing.T) {
		tmpDir := t.TempDir()
		path := filepath.Join(tmpDir, "test.run")

		// Create unsorted rows
		rows := []*extsort.PrefixRow{
			{Prefix: "z/", Depth: 1, Count: 1, TotalBytes: 100},
			{Prefix: "a/", Depth: 1, Count: 2, TotalBytes: 200},
			{Prefix: "m/", Depth: 1, Count: 3, TotalBytes: 300},
		}

		writer, err := extsort.NewRunWriter(path, 0)
		if err != nil {
			t.Fatalf("create writer: %v", err)
		}
		if err := writer.WriteSorted(rows); err != nil {
			t.Fatalf("write sorted: %v", err)
		}
		if err := writer.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		// Read back and verify sorted order
		reader, err := extsort.OpenRunFile(path, 0)
		if err != nil {
			t.Fatalf("open reader: %v", err)
		}
		defer reader.Close()

		expectedOrder := []string{"a/", "m/", "z/"}
		got := readAllRows(t, reader)
		if len(got) != len(expectedOrder) {
			t.Fatalf("read %d rows, want %d", len(got), len(expectedOrder))
		}
		for i, row := range got {
			if row.Prefix != expectedOrder[i] {
				t.Errorf("row %d: expected prefix %q, got %q", i, expectedOrder[i], row.Prefix)
			}
		}
	})

	t.Run("large file with many rows", func(t *testing.T) {
		tmpDir := t.TempDir()
		path := filepath.Join(tmpDir, "large.run")

		const numRows = 10000

		// Write many rows
		writer, err := extsort.NewRunWriter(path, 0)
		if err != nil {
			t.Fatalf("create writer: %v", err)
		}
		for i := range numRows {
			row := &extsort.PrefixRow{
				Prefix:     fmt.Sprintf("prefix/%05d/", i),
				Depth:      2,
				Count:      uint64(i + 1),
				TotalBytes: uint64((i + 1) * 100),
			}
			if err := writer.Write(row); err != nil {
				t.Fatalf("write row %d: %v", i, err)
			}
		}
		if err := writer.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		// Verify count
		reader, err := extsort.OpenRunFile(path, 0)
		if err != nil {
			t.Fatalf("open reader: %v", err)
		}
		defer reader.Close()

		if reader.Count() != numRows {
			t.Errorf("expected count %d, got %d", numRows, reader.Count())
		}

		got := readAllRows(t, reader)
		if len(got) != numRows {
			t.Fatalf("read %d rows, want %d", len(got), numRows)
		}
		for i, row := range got {
			expectedPrefix := fmt.Sprintf("prefix/%05d/", i)
			if row.Prefix != expectedPrefix {
				t.Errorf("row %d: expected prefix %q, got %q", i, expectedPrefix, row.Prefix)
			}
			if row.Count != uint64(i+1) {
				t.Errorf("row %d: expected count %d, got %d", i, i+1, row.Count)
			}
		}
	})

	t.Run("remove file", func(t *testing.T) {
		tmpDir := t.TempDir()
		path := filepath.Join(tmpDir, "test.run")

		writer, err := extsort.NewRunWriter(path, 0)
		if err != nil {
			t.Fatalf("create writer: %v", err)
		}
		writer.Write(&extsort.PrefixRow{Prefix: "test/"})
		writer.Close()

		reader, err := extsort.OpenRunFile(path, 0)
		if err != nil {
			t.Fatalf("open reader: %v", err)
		}

		if err := reader.Remove(); err != nil {
			t.Fatalf("remove: %v", err)
		}

		// Verify file is gone
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Error("expected file to be removed")
		}
	})
}

// TestRunFileSize checks that front coding leaves the rows of a run at
// most half their plain size.
func TestRunFileSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "size.run")

	const numRows = 5000
	rows := make([]*extsort.PrefixRow, numRows)
	var rawSize int64
	for i := range numRows {
		rows[i] = &extsort.PrefixRow{
			Prefix:     fmt.Sprintf("s3://my-bucket/data/year=2024/month=%02d/day=%02d/file_%08d.parquet", i%12+1, i%28+1, i),
			Depth:      6,
			Count:      uint64(i + 1),
			TotalBytes: uint64((i + 1) * 1024),
		}
		// Length, prefix, depth, count, bytes.
		rawSize += int64(4 + len(rows[i].Prefix) + 2 + 8 + 8)
	}

	writer, err := extsort.NewRunWriter(path, 0)
	if err != nil {
		t.Fatalf("create writer: %v", err)
	}
	if err := writer.WriteSorted(rows); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Size() > rawSize/2 {
		t.Errorf("%d bytes for rows of %d", info.Size(), rawSize)
	}
}

// TestRunFileRefusesDamage: a run with any bit changed, cut short or
// added to does not read to a clean end.
func TestRunFileRefusesDamage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "damaged.run")
	writer, err := extsort.NewRunWriter(path, 0)
	if err != nil {
		t.Fatalf("create writer: %v", err)
	}
	for i := range 20 {
		if err := writer.Write(&extsort.PrefixRow{Prefix: fmt.Sprintf("p%02d/", i), Depth: 1, Count: 300, TotalBytes: 1 << 20}); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	whole, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	path = filepath.Join(t.TempDir(), "copy.run")
	readToEnd := func(data []byte) error {
		if err := os.WriteFile(path, data, 0o600); err != nil { //nolint:gosec // a file in the test's own directory
			t.Fatalf("write file: %v", err)
		}
		reader, err := extsort.OpenRunFile(path, 4096)
		if err != nil {
			return err //nolint:wrapcheck // the test only looks for io.EOF
		}
		defer reader.Close()
		for {
			var row extsort.PrefixRow
			if err := reader.ReadInto(&row); err != nil {
				return err //nolint:wrapcheck // the test only looks for io.EOF
			}
		}
	}
	if err := readToEnd(whole); !errors.Is(err, io.EOF) {
		t.Fatalf("whole run: %v, want io.EOF", err)
	}
	for i := range whole {
		for bit := range 8 {
			bad := bytes.Clone(whole)
			bad[i] ^= 1 << bit
			if err := readToEnd(bad); errors.Is(err, io.EOF) {
				t.Errorf("bit %d of byte %d of %d changed, and the run read to a clean end", bit, i, len(whole))
			}
		}
	}
	for _, bad := range [][]byte{whole[:len(whole)-1], append(bytes.Clone(whole), 0)} {
		if err := readToEnd(bad); errors.Is(err, io.EOF) {
			t.Errorf("%d bytes of %d read to a clean end", len(bad), len(whole))
		}
	}
}

func TestRunFileEmpty(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "empty.run")

	writer, err := extsort.NewRunWriter(path, 0)
	if err != nil {
		t.Fatalf("create writer: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}

	reader, err := extsort.OpenRunFile(path, 0)
	if err != nil {
		t.Fatalf("open reader: %v", err)
	}
	defer reader.Close()

	if reader.Count() != 0 {
		t.Errorf("expected count 0, got %d", reader.Count())
	}

	var row extsort.PrefixRow
	if err := reader.ReadInto(&row); !errors.Is(err, io.EOF) {
		t.Errorf("expected EOF on empty file, got %v", err)
	}
}
