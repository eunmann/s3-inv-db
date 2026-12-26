package s3fetch

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

var (
	errNoETag  = errors.New("object has no ETag to detect a change by")
	errBadSpan = errors.New("span is outside the object")
)

// rangeSizes sizes a RangeReader's GETs and memory.
type rangeSizes struct {
	// tail is the bytes kept from the object's end.
	tail int64
	// buffer is the longest run of bytes read into memory; a longer
	// span is read from its response.
	buffer int64
	// window is the bytes requested and not yet read past which no more
	// row groups are requested ahead.
	window int64
	// attempts is the GETs made in a row without reading a new byte
	// before a body error fails the read.
	attempts int
}

// Default range sizes. The tail holds a Parquet footer and the small
// columns before it, or a small file whole. Each GET costs about what
// 2 MiB more of an open one does, so a 256 KiB run is worth reading
// whole, gaps included, and a 2 MiB window hides the GETs of small row
// groups. A reader holds at most the tail, the window and the runs of
// one row group, each up to buffer.
const (
	rangeTail   = 64 << 10
	rangeBuffer = 256 << 10
	rangeWindow = 2 << 20
)

func defaultRangeSizes() rangeSizes {
	return rangeSizes{tail: rangeTail, buffer: rangeBuffer, window: rangeWindow, attempts: streamAttempts}
}

// Span is a range of an object's bytes, [Start, End).
type Span struct {
	Start, End int64
}

// RangeReader is the io.ReaderAt of an object of which only some spans
// are read, each front to back: a Parquet file's columns. It downloads
// those, the object's end and nothing else, with no temp file.
//
// Every GET is If-Match the object's ETag, and its response must be the
// bytes asked for of an object of the same ETag and size, or the read
// fails. A body that fails is requested again from where it stopped, up
// to three times in a row without progress; the SDK backs off and
// retries the GETs themselves. S3 sends a checksum only for a whole
// object or part, so the SDK checks one only for an object that fits in
// the tail.
//
// The GETs of the spans about to be read are made together. Those of a
// file not read yet, and those ahead of the reader, take a slot of the
// Downloader's GET cap if one is free; those the reader needs don't wait
// for one. A RangeReader is not safe for concurrent use.
type RangeReader struct {
	ctx     context.Context //nolint:containedctx // io.ReaderAt has no context
	cancel  context.CancelFunc
	gets    *boundedGets
	sizes   rangeSizes
	bucket  string
	key     string
	etag    string
	size    int64
	tail    []byte
	tailAt  int64
	order   []*rangeRun // as read
	byStart []*rangeRun
	next    int   // the first of order not requested
	ahead   int64 // bytes requested and not yet read
	wg      sync.WaitGroup
	numGets atomic.Int64
	numRead atomic.Int64
	closed  bool
}

// rangeRun is one GET's bytes: a span longer than the buffer size, read
// from the body, or one or more shorter ones, read into buf.
type rangeRun struct {
	err       error
	done      chan struct{} // closed once buf is filled or body is open
	release   func()        // frees the GET's slot, if it has one
	body      rangeBody
	buf       []byte
	start     int64
	end       int64
	unread    int64 // the spans' bytes left in buf
	group     int
	streamed  bool
	requested bool
	overlaps  bool
}

// OpenRanges opens s3://bucket/key to read some of its bytes, and reads
// its end. Close ends every GET the reader started and waits for them.
func (d *Downloader) OpenRanges(ctx context.Context, bucket, key string) (*RangeReader, error) {
	return openRanges(ctx, d.gets, d.ranges, bucket, key)
}

func openRanges(ctx context.Context, gets *boundedGets, sizes rangeSizes, bucket, key string) (*RangeReader, error) {
	ctx, cancel := context.WithCancel(ctx)
	r := &RangeReader{ctx: ctx, cancel: cancel, gets: gets, sizes: sizes, bucket: bucket, key: key}
	if err := r.readTail(); err != nil {
		cancel()

		return nil, fmt.Errorf("get the end of s3://%s/%s: %w", bucket, key, err)
	}

	return r, nil
}

func (r *RangeReader) readTail() error {
	out, err := r.get(fmt.Sprintf("bytes=-%d", r.sizes.tail))
	if err != nil {
		return err
	}
	b := rangeBody{r: r, body: out.Body}
	defer b.close()
	got, err := responseRange(out)
	if err != nil {
		return err
	}
	if got.length != min(r.sizes.tail, got.total) || got.start+got.length != got.total {
		return fmt.Errorf("%w: asked for the last %d bytes, got %d+%d of %d", errPartRange, r.sizes.tail, got.start, got.length, got.total)
	}
	r.etag, r.size, r.tailAt = aws.ToString(out.ETag), got.total, got.start
	if r.etag == "" {
		return errNoETag
	}
	b.at, b.end = got.start, got.total
	r.tail = make([]byte, got.length)

	return b.readFull(r.tail)
}

// Size is the object's size in bytes.
func (r *RangeReader) Size() int64 { return r.size }

// Requests is the GETs made so far, the SDK's own retries aside, and the
// bytes read from them.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (r *RangeReader) Requests() (int64, int64) { return r.numGets.Load(), r.numRead.Load() }

// SetSpans gives the spans ReadAt is about to read, and requests the
// first. The spans of a group are read side by side, and one group after
// another. ReadAt still reads any other byte, with a GET for each call.
func (r *RangeReader) SetSpans(groups [][]Span) error {
	for _, spans := range groups {
		for _, s := range spans {
			if s.Start < 0 || s.End < s.Start || s.End > r.size {
				return fmt.Errorf("%w: bytes %d to %d of %d in s3://%s/%s", errBadSpan, s.Start, s.End, r.size, r.bucket, r.key)
			}
		}
	}
	r.order = planRuns(groups, r.tailAt, r.sizes.buffer)
	r.byStart = slices.SortedFunc(slices.Values(r.order), func(a, b *rangeRun) int { return cmp.Compare(a.start, b.start) })
	// Only a malformed file's spans overlap; ReadAt reads those one GET
	// at a time.
	end := int64(0)
	for _, run := range r.byStart {
		run.overlaps = run.start < end
		end = max(end, run.end)
	}
	overlaps := func(run *rangeRun) bool { return run.overlaps }
	r.order, r.byStart = slices.DeleteFunc(r.order, overlaps), slices.DeleteFunc(r.byStart, overlaps)
	r.requestAhead()

	return nil
}

// planRuns joins spans that fit in one buffer, gaps included, into runs.
// Bytes from limit on are left out: the tail has them.
func planRuns(groups [][]Span, limit, buffer int64) []*rangeRun {
	var runs []*rangeRun
	for group, spans := range groups {
		byStart := slices.SortedFunc(slices.Values(spans), func(a, b Span) int { return cmp.Compare(a.Start, b.Start) })
		for _, s := range byStart {
			end := min(s.End, limit)
			if s.Start >= end {
				continue
			}
			if n := len(runs); n > 0 {
				if last := runs[n-1]; s.Start >= last.end && end-last.start <= buffer {
					last.end = end
					last.unread += end - s.Start

					continue
				}
			}
			runs = append(runs, &rangeRun{
				start: s.Start, end: end, unread: end - s.Start, group: group,
				streamed: end-s.Start > buffer, done: make(chan struct{}),
			})
		}
	}

	return runs
}

// ReadAt implements io.ReaderAt.
func (r *RangeReader) ReadAt(p []byte, off int64) (int, error) {
	if r.closed {
		return 0, errStreamClosed
	}
	if off < 0 {
		return 0, fmt.Errorf("%w: byte %d of s3://%s/%s", errBadSpan, off, r.bucket, r.key)
	}
	if off >= r.size {
		return 0, io.EOF
	}
	n := 0
	if off < r.tailAt {
		n = int(min(int64(len(p)), r.tailAt-off))
		if err := r.readBody(p[:n], off); err != nil {
			return 0, fmt.Errorf("read s3://%s/%s at byte %d: %w", r.bucket, r.key, off, notEOF(err))
		}
	}
	if n < len(p) {
		n += copy(p[n:], r.tail[off+int64(n)-r.tailAt:])
	}
	if n < len(p) {
		return n, io.EOF
	}

	return n, nil
}

// notEOF hides an io.EOF that err wraps, as a dropped connection's does:
// a Parquet reader takes it for the end of the column.
func notEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: %s", io.ErrUnexpectedEOF, err.Error())
	}

	return err
}

// readBody reads p, which ends before the tail.
func (r *RangeReader) readBody(p []byte, off int64) error {
	run := r.runOf(off, off+int64(len(p)))
	if run == nil {
		return r.readOnce(p, off)
	}
	r.request(run)
	<-run.done
	if run.err != nil {
		return run.err
	}
	read := r.readStored
	if run.streamed {
		read = r.readStreamed
	}
	if err := read(run, p, off); err != nil {
		return err
	}
	r.requestAhead()

	return nil
}

func (r *RangeReader) readStreamed(run *rangeRun, p []byte, off int64) error {
	if off != run.body.at {
		return r.readOnce(p, off)
	}
	if err := run.body.readFull(p); err != nil {
		return err
	}
	r.ahead -= int64(len(p))
	if run.body.at == run.end {
		run.free()
	}

	return nil
}

func (r *RangeReader) readStored(run *rangeRun, p []byte, off int64) error {
	if run.buf == nil {
		return r.readOnce(p, off)
	}
	copy(p, run.buf[off-run.start:])
	run.unread -= int64(len(p))
	if run.unread <= 0 {
		run.buf = nil
		r.ahead -= run.end - run.start
	}

	return nil
}

// runOf returns the run that holds the bytes [start, end), or nil.
func (r *RangeReader) runOf(start, end int64) *rangeRun {
	i, found := slices.BinarySearchFunc(r.byStart, start, func(run *rangeRun, start int64) int { return cmp.Compare(run.start, start) })
	if !found {
		i--
	}
	if i < 0 || end > r.byStart[i].end {
		return nil
	}

	return r.byStart[i]
}

// readOnce reads bytes no run has, or has given already, with their own GET.
func (r *RangeReader) readOnce(p []byte, off int64) error {
	b := rangeBody{r: r, at: off, end: off + int64(len(p))}
	defer b.close()

	return b.readFull(p)
}

// request makes the GETs of the reader's row group that aren't made yet.
func (r *RangeReader) request(run *rangeRun) {
	if run.requested {
		return
	}
	for ; r.next < len(r.order) && r.order[r.next].group <= run.group; r.next++ {
		if next := r.order[r.next]; next.group == run.group {
			r.start(next, nil)
		}
	}
	if !run.requested {
		r.start(run, nil)
	}
}

// requestAhead makes the GETs of the next row groups until the window is
// full or no GET slot is free.
func (r *RangeReader) requestAhead() {
	group := -1
	for ; r.next < len(r.order); r.next++ {
		run := r.order[r.next]
		if run.group != group && r.ahead >= r.sizes.window || !r.gets.tryAcquire() {
			return
		}
		group = run.group
		r.start(run, r.gets.release)
	}
}

func (r *RangeReader) start(run *rangeRun, release func()) {
	run.requested, run.release = true, release
	run.body = rangeBody{r: r, at: run.start, end: run.end}
	r.ahead += run.end - run.start
	r.wg.Go(func() {
		defer close(run.done)
		if run.streamed {
			if run.err = run.body.open(); run.err != nil {
				run.free()
			}

			return
		}
		defer run.free()
		buf := make([]byte, run.end-run.start)
		if run.err = run.body.readFull(buf); run.err == nil {
			run.buf = buf
		}
	})
}

// free closes the run's body and gives back its GET slot.
func (run *rangeRun) free() {
	run.body.close()
	if run.release != nil {
		run.release()
		run.release = nil
	}
}

// get makes a GET of the range rng, If-Match the object's ETag once it is known.
func (r *RangeReader) get(rng string) (*s3.GetObjectOutput, error) {
	in := &s3.GetObjectInput{Bucket: aws.String(r.bucket), Key: aws.String(r.key), Range: aws.String(rng)}
	if r.etag != "" {
		in.IfMatch = aws.String(r.etag)
	}
	r.numGets.Add(1)
	out, err := r.gets.client.GetObject(r.ctx, in, quietChecksums)
	if err != nil {
		return nil, fmt.Errorf("get %s: %w", rng, err)
	}

	return out, nil
}

// quietChecksums stops the SDK printing a line for every response that
// has no checksum, as a range's has not.
func quietChecksums(o *s3.Options) { o.DisableLogOutputChecksumValidationSkipped = true }

// Close stops every GET and waits for them. Safe to call more than once.
func (r *RangeReader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.cancel()
	r.wg.Wait()
	for _, run := range r.order {
		run.free()
	}
	r.order, r.byStart, r.tail = nil, nil, nil

	return nil
}

// rangeBody reads the bytes [at, end) front to back, from one GET unless
// its body fails.
type rangeBody struct {
	r    *RangeReader
	body io.ReadCloser // nil when no GET is open
	at   int64
	end  int64
}

// open requests the rest of the range and checks the response is it.
func (b *rangeBody) open() error {
	out, err := b.r.get(fmt.Sprintf("bytes=%d-%d", b.at, b.end-1))
	if err != nil {
		return err
	}
	got, err := responseRange(out)
	switch etag := aws.ToString(out.ETag); {
	case err != nil:
	case etag != b.r.etag:
		err = fmt.Errorf("%w: its ETag is %s, was %s", errObjectChanged, etag, b.r.etag)
	case got.total != b.r.size:
		err = fmt.Errorf("%w: it has %d bytes, had %d", errObjectChanged, got.total, b.r.size)
	case got.start != b.at || got.length != b.end-b.at:
		err = fmt.Errorf("%w: asked for bytes %d+%d, got %d+%d", errPartRange, b.at, b.end-b.at, got.start, got.length)
	}
	if err != nil {
		_ = out.Body.Close()

		return err
	}
	b.body = out.Body

	return nil
}

// readFull fills p with the next bytes, requesting the rest of the range
// again when its body fails.
func (b *rangeBody) readFull(p []byte) error {
	for misses := 0; len(p) > 0; {
		if b.body == nil {
			if err := b.open(); err != nil {
				return err
			}
		}
		n, err := io.ReadFull(b.body, p)
		p = p[n:]
		b.at += int64(n)
		b.r.numRead.Add(int64(n))
		if err == nil {
			break
		}
		b.close()
		if b.r.ctx.Err() != nil {
			return context.Cause(b.r.ctx) //nolint:wrapcheck // ReadAt says what was read
		}
		if n > 0 {
			misses = 0
		}
		misses++
		if misses >= b.r.sizes.attempts {
			return fmt.Errorf("bytes %d to %d, attempt %d: %w", b.at, b.end, misses, err)
		}
	}
	if b.at == b.end && b.body != nil {
		return b.finish()
	}

	return nil
}

// finish reads the body's end, where the SDK checks a checksum if S3 sent
// one, and closes it.
func (b *rangeBody) finish() error {
	defer b.close()
	var extra [1]byte
	n, err := io.ReadFull(b.body, extra[:])
	if n > 0 {
		return fmt.Errorf("%w: its body is longer than asked for", errPartRange)
	}
	if !errors.Is(err, io.EOF) {
		return fmt.Errorf("end at byte %d: %w", b.end, err)
	}

	return nil
}

func (b *rangeBody) close() {
	if b.body != nil {
		_ = b.body.Close()
		b.body = nil
	}
}
