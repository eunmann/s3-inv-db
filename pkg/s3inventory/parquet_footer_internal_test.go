package s3inventory

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

// footerTrailer is the footer's length and the magic after it.
const footerTrailer = 8

// editFooter returns the Parquet file data with its footer changed by edit.
func editFooter(t *testing.T, data []byte, edit func(*format.FileMetaData)) []byte {
	t.Helper()
	end := len(data) - footerTrailer
	start := end - int(binary.LittleEndian.Uint32(data[end:]))
	var meta format.FileMetaData
	if err := thrift.Unmarshal(new(thrift.CompactProtocol), data[start:end], &meta); err != nil {
		t.Fatal(err)
	}
	edit(&meta)
	footer, err := thrift.Marshal(new(thrift.CompactProtocol), &meta)
	if err != nil {
		t.Fatal(err)
	}
	out := append(bytes.Clone(data[:start]), footer...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(footer)))

	return append(out, "PAR1"...)
}

func plainFile(t *testing.T, opts ...parquet.WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := parquet.Write(&buf, plainRecords(), opts...); err != nil {
		t.Fatal(err)
	}

	return buf.Bytes()
}

// drain reads r to its end and returns its error, nil for io.EOF.
func drain(r *ParquetReader) error {
	for {
		if _, err := r.Next(); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}

			return err
		}
	}
}

// A row group whose every column ends early together, so none disagrees
// with another, still fails: the footer says how many rows it has.
func TestParquetReader_MissingRowsFail(t *testing.T) {
	data := editFooter(t, plainFile(t, parquet.MaxRowsPerRowGroup(1500)), func(m *format.FileMetaData) {
		m.RowGroups[1].NumRows++
	})
	r, err := NewParquetReaderFromReaderAt(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err := drain(r); !errors.Is(err, ErrRowsMissing) {
		t.Errorf("reading a group short of a row: err = %v, want %v", err, ErrRowsMissing)
	}
}
