package format

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"os"
	"path/filepath"
)

// Patched core fields. A field's width is set by the values most rows
// need, not by its largest value: the root and the top levels carry
// bucket-wide totals that would otherwise widen every row. A value that
// doesn't fit its field is stored as the field's all-ones sentinel, the
// row's bit is set in core_patch.rows, and its exact count, bytes and
// child start go to core_patch.bin at the rank of that bit. The builder
// picks the widths that make the core files smallest; when no narrower
// width pays for its exceptions, there are none and no patch files.
const (
	CorePatchFile     = "core_patch.bin"
	CorePatchRowsFile = "core_patch.rows"

	// Each exception is three uint64s: count, bytes, child start.
	corePatchRowBytes = 8 * patchedFields
)

// patchedFields are the core fields that can be patched.
const patchedFields = 3

// fieldNeed is the narrowest width, 1..8, that stores v without an
// exception. Below 8 bytes the all-ones value is the sentinel, so it
// needs the next width up; at 8 bytes every value fits.
func fieldNeed(v uint64) uint8 {
	// v fits width w below 8 when v+1 has at most 8w bits.
	if v == math.MaxUint64 {
		return 8
	}
	const bitsPerByte = 8
	need := (bits.Len64(v+1) + bitsPerByte - 1) / bitsPerByte

	return uint8(max(1, need))
}

// patchChoice is a set of field widths, the exceptions they cause and
// the bytes they cost.
type patchChoice struct {
	count, bytes, size uint8
	exceptions         uint64
	cost               uint64
}

// patchCost is the bytes rows take with the given widths: the
// patched fields of every row, plus, if any row is an exception, its
// patch row and the per-row bit vector.
func patchCost(rows uint64, wc, wb, ws uint8, exceptions uint64) uint64 {
	cost := rows * uint64(wc+wb+ws)
	if exceptions > 0 {
		words := bitWords(rows)
		cost += exceptions*corePatchRowBytes + HeaderSize*2 + 8*words + 8*((words+rankBlockWords-1)/rankBlockWords)
	}

	return cost
}

// maxPatchRatePPM bounds the share of rows that are exceptions, in
// parts per million. An exception costs a rank and a table read, and
// exceptions sit on the rows listings read most (the upper levels): on
// the benchmark fixture the smallest layout patched 3.4% of rows and
// made top-N over children 31% slower; capped at 0.5% it patches 0.04%,
// costs 0.15 B per prefix more and top-N is within 4% (#54).
const maxPatchRatePPM = 5000

// patchFeasible reports whether e exceptions in rows are within
// maxPatchRatePPM.
func patchFeasible(e, rows uint64) bool {
	return e*1_000_000 <= maxPatchRatePPM*rows
}

// choosePatch returns the widths that minimise patchCost for rows
// among those that keep exceptions within maxPatchRatePPM, given the
// rows whose count, bytes or child start need more than each set of
// widths. Ties keep the wider widths, which have fewer exceptions to
// look up.
func choosePatch(rows uint64, exceptions func(wc, wb, ws uint8) uint64) patchChoice {
	best := patchChoice{count: 8, bytes: 8, size: 8, cost: ^uint64(0)}
	for wc := uint8(8); wc >= 1; wc-- {
		for wb := uint8(8); wb >= 1; wb-- {
			for ws := uint8(8); ws >= 1; ws-- {
				e := exceptions(wc, wb, ws)
				if !patchFeasible(e, rows) {
					continue
				}
				if cost := patchCost(rows, wc, wb, ws, e); cost < best.cost {
					best = patchChoice{count: wc, bytes: wb, size: ws, exceptions: e, cost: cost}
				}
			}
		}
	}

	return best
}

// patchFiles names a patched file's exceptions, a table of fields
// uint64s each, and the bit vector of the rows that are ones.
type patchFiles struct {
	table, rows string
	fields      int
}

//nolint:gochecknoglobals // immutable names
var corePatchFiles = patchFiles{table: CorePatchFile, rows: CorePatchRowsFile, fields: patchedFields}

// patchWriter writes the exceptions of a patched file.
type patchWriter struct {
	names patchFiles
	path  string
	f     *hashedFile
	bw    *bufio.Writer
	rows  *rankedBitsWriter
	n     uint64
}

func newPatchWriter(dir string, names patchFiles, sums *Checksums) (*patchWriter, error) {
	path := filepath.Join(dir, names.table)
	f, err := createHashedFile(path, sums)
	if err != nil {
		return nil, err
	}
	rows, err := newRankedBitsWriter(filepath.Join(dir, names.rows), sums)
	if err != nil {
		return nil, errors.Join(err, f.Close(), removeIfErr(path))
	}
	w := &patchWriter{names: names, path: path, f: f, bw: bufio.NewWriterSize(f, writeBufSize), rows: rows}
	// The exceptions start after the header, which close writes with
	// their count.
	if err := f.seek(HeaderSize); err != nil {
		return nil, errors.Join(fmt.Errorf("skip %s header: %w", names.table, err), w.abort())
	}

	return w, nil
}

// add records whether the next row is an exception, and if it is, its
// exact values.
func (w *patchWriter) add(exception bool, vals ...uint64) error {
	if err := w.rows.add(exception); err != nil {
		return err
	}
	if !exception {
		return nil
	}

	return w.put(vals)
}

// addRange records the next n rows: bit i of rows is whether row i is an
// exception, and vals holds each exception's fields, in row order.
func (w *patchWriter) addRange(rows []uint64, n uint64, vals []uint64) error {
	if err := w.rows.addBits(rows, n); err != nil {
		return err
	}

	return w.put(vals)
}

func (w *patchWriter) put(vals []uint64) error {
	for _, v := range vals {
		if err := putU64(w.bw, v); err != nil {
			return fmt.Errorf("write %s: %w", w.names.table, err)
		}
	}
	w.n += uint64(len(vals) / w.names.fields)

	return nil
}

func (w *patchWriter) close() error {
	if err := w.bw.Flush(); err != nil {
		return errors.Join(fmt.Errorf("flush %s: %w", w.names.table, err), w.abort())
	}
	head := EncodeHeader(Header{Magic: MagicNumber, Version: Version, Count: w.n, Width: uint32(8 * w.names.fields)})
	if _, err := w.f.WriteAt(head, 0); err != nil {
		return errors.Join(fmt.Errorf("write %s header: %w", w.names.table, err), w.abort())
	}
	w.f.startWriteback()
	if err := w.f.Close(); err != nil {
		return errors.Join(fmt.Errorf("close %s: %w", w.names.table, err), w.rows.abort(), removeIfErr(w.path))
	}
	if err := w.rows.close(); err != nil {
		return errors.Join(err, removeIfErr(w.path))
	}

	return nil
}

func (w *patchWriter) abort() error {
	return errors.Join(w.f.Close(), removeIfErr(w.path), w.rows.abort())
}

// patchReader reads a patched file's exceptions.
type patchReader struct {
	names patchFiles
	table *MmapFile
	rows  *rankedBitsReader
}

// openPatch opens the exceptions names in dir of a file of rowCount
// rows, or returns nil when it has none.
func openPatch(dir string, names patchFiles, rowCount uint64) (*patchReader, error) {
	path := filepath.Join(dir, names.table)
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil, nil //nolint:nilnil // no patch files: no exceptions
	}
	table, err := OpenMmap(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", names.table, err)
	}
	rows, err := openRankedBits(filepath.Join(dir, names.rows))
	if err != nil {
		return nil, errors.Join(err, table.Close())
	}
	p := &patchReader{names: names, table: table, rows: rows}
	if err := p.check(rowCount); err != nil {
		return nil, errors.Join(err, p.close())
	}

	return p, nil
}

func (p *patchReader) check(rowCount uint64) error {
	data := p.table.Data()
	if len(data) < HeaderSize {
		return fmt.Errorf("%s: %w", p.names.table, ErrInvalidHeader)
	}
	header, err := DecodeHeader(data[:HeaderSize])
	if err != nil {
		return fmt.Errorf("decode %s header: %w", p.names.table, err)
	}
	if header.Magic != MagicNumber {
		return ErrMagicMismatch
	}
	if header.Version != Version {
		return ErrVersionMismatch
	}
	// Check the bit vector's length before ranking it: rank past its end
	// would read past the file.
	if p.rows.n != rowCount {
		return fmt.Errorf("%w: %s has %d rows, the file it patches %d", errCoreStatsRowWidth, p.names.rows, p.rows.n, rowCount)
	}
	rowBytes := uint64(8 * p.names.fields)
	if marked := p.rows.rank(rowCount); uint64(header.Width) != rowBytes || marked != header.Count {
		return fmt.Errorf("%w: %s has %d exceptions of %d bytes for %d marked rows",
			errCoreStatsRowWidth, p.names.table, header.Count, header.Width, marked)
	}
	if want := uint64(HeaderSize) + header.Count*rowBytes; uint64(len(data)) < want {
		return fmt.Errorf("%w: %s %d < %d", ErrFileTooSmall, p.names.table, len(data), want)
	}

	return nil
}

// value returns field f of the exception at row pos, whose bit must be
// set.
func (p *patchReader) value(pos uint64, f int) uint64 {
	off := HeaderSize + 8*(p.rows.rank(pos)*uint64(p.names.fields)+uint64(f))

	return binary.LittleEndian.Uint64(p.table.Data()[off:])
}

func (p *patchReader) close() error {
	if p == nil {
		return nil
	}

	return errors.Join(p.table.Close(), p.rows.close())
}
