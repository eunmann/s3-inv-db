package s3fetch

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/logging"
)

// rangeServer serves an object by byte range as S3 does, honouring
// If-Match. Answer may change a GET's response, or replace its body.
type rangeServer struct {
	answer    func(get int, rng string, out *s3.GetObjectOutput) error
	data      []byte
	etag      string
	noIfMatch bool

	mu     sync.Mutex
	ranges []string
	open   int
	peak   int
}

// closeCounted calls closed on the first Close.
type closeCounted struct {
	io.ReadCloser

	closed func()
	once   sync.Once
}

func (c *closeCounted) Close() error {
	c.once.Do(c.closed)

	return c.ReadCloser.Close() //nolint:wrapcheck // passes the body's own close error through
}

func newRangeServer(data []byte) *rangeServer { return &rangeServer{data: data, etag: `"e1"`} }

func (f *rangeServer) GetObject(ctx context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx) //nolint:wrapcheck // the SDK's part
	}
	rng := aws.ToString(in.Range)
	f.mu.Lock()
	f.ranges = append(f.ranges, rng)
	get := len(f.ranges)
	f.mu.Unlock()
	if !f.noIfMatch && in.IfMatch != nil && *in.IfMatch != f.etag {
		return nil, errPrecondition
	}
	size := int64(len(f.data))
	var start, last int64
	if n, _ := fmt.Sscanf(rng, "bytes=%d-%d", &start, &last); n == 1 {
		start, last = max(size+start, 0), size-1
	}
	body := f.data[start:min(last+1, size)]
	out := &s3.GetObjectOutput{
		ETag:          aws.String(f.etag),
		ContentLength: aws.Int64(int64(len(body))),
		ContentRange:  aws.String(fmt.Sprintf("bytes %d-%d/%d", start, start+int64(len(body))-1, size)),
		Body:          io.NopCloser(bytes.NewReader(body)),
	}
	if f.answer != nil {
		if err := f.answer(get, rng, out); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	f.open++
	f.peak = max(f.peak, f.open)
	f.mu.Unlock()
	out.Body = &closeCounted{ReadCloser: out.Body, closed: func() {
		f.mu.Lock()
		f.open--
		f.mu.Unlock()
	}}

	return out, nil
}

func (f *rangeServer) gets() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.ranges)
}

func (f *rangeServer) openBodies() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.open
}

// testRangeSizes: small enough that small objects use every path.
func testRangeSizes() rangeSizes {
	return rangeSizes{tail: 100, buffer: 1000, window: 4000, attempts: 3}
}

func openTestRanges(t *testing.T, srv *rangeServer, slots int) (*RangeReader, *boundedGets) {
	t.Helper()
	gets := newBoundedGets(srv, slots)
	r, err := openRanges(t.Context(), gets, testRangeSizes(), "bkt", "key")
	if err != nil {
		t.Fatalf("openRanges: %v", err)
	}
	t.Cleanup(func() {
		_ = r.Close()
		if n := srv.openBodies(); n != 0 {
			t.Errorf("%d response bodies left open after Close", n)
		}
		if n := len(gets.slots); n != 0 {
			t.Errorf("%d GET slots held after Close", n)
		}
	})

	return r, gets
}

// readGroups reads each group's spans side by side, step bytes at a
// time, as a Parquet reader does its columns.
func readGroups(r *RangeReader, data []byte, groups [][]Span, step int64) error {
	for g, spans := range groups {
		for off := int64(0); ; off += step {
			left := false
			for _, s := range spans {
				at := s.Start + off
				if at >= s.End {
					continue
				}
				left = true
				p := make([]byte, min(step, s.End-at))
				if _, err := r.ReadAt(p, at); err != nil {
					return err
				}
				if !bytes.Equal(p, data[at:at+int64(len(p))]) {
					return fmt.Errorf("group %d: bytes %d+%d differ from the object's", g, at, len(p)) //nolint:err113 // a test failure's text
				}
			}
			if !left {
				break
			}
		}
	}

	return nil
}

func TestRangeReader_ReadsSpans(t *testing.T) {
	data := testData(50_000)
	for name, c := range map[string]struct {
		groups [][]Span
		gets   int // the tail's included
	}{
		"no_spans":              {nil, 1},
		"streamed":              {[][]Span{{{10, 20_000}, {30_000, 45_000}}}, 3},
		"small_joined":          {[][]Span{{{100, 300}, {300, 350}, {700, 1100}, {5000, 5001}}}, 3},
		"joined_across_groups":  {[][]Span{{{100, 300}}, {{350, 400}}, {{900, 1000}}}, 2},
		"in_the_tail":           {[][]Span{{{49_950, 49_960}, {49_900, 49_950}}}, 1},
		"across_the_tail":       {[][]Span{{{49_000, 50_000}, {20_000, 29_000}}}, 3},
		"empty_span":            {[][]Span{{{5, 5}, {10, 20}}}, 2},
		"no_group_spans":        {[][]Span{nil, {{10, 20}}, nil}, 2},
		"columns_out_of_order":  {[][]Span{{{30_000, 40_000}, {20, 60}, {10_000, 20_000}}}, 4},
		"groups_out_of_order":   {[][]Span{{{30_000, 40_000}}, {{0, 9_000}}, {{10_000, 10_900}}}, 4},
		"many_groups":           {manyGroups(24, 2000, 300), 25},
		"whole_object_one_span": {[][]Span{{{0, 50_000}}}, 2},
	} {
		for _, step := range []int64{64, 1000, 7777} {
			t.Run(fmt.Sprintf("%s/%d", name, step), func(t *testing.T) {
				srv := newRangeServer(data)
				r, _ := openTestRanges(t, srv, 32)
				if err := r.SetSpans(c.groups); err != nil {
					t.Fatal(err)
				}
				if err := readGroups(r, data, c.groups, step); err != nil {
					t.Fatal(err)
				}
				if got := srv.gets(); len(got) != c.gets {
					t.Errorf("%d GETs, want %d: %v", len(got), c.gets, got)
				}
				if gets, _ := r.Requests(); int(gets) != c.gets {
					t.Errorf("Requests says %d GETs, want %d", gets, c.gets)
				}
			})
		}
	}
}

// manyGroups is n groups of one size-byte span every stride bytes.
func manyGroups(n int, stride, size int64) [][]Span {
	groups := make([][]Span, n)
	for i := range groups {
		at := int64(i) * stride
		groups[i] = []Span{{at, at + size}}
	}

	return groups
}

// Spans that overlap, and reads that are not front to back, still give
// the object's bytes.
func TestRangeReader_OddReadsAreExact(t *testing.T) {
	data := testData(50_000)
	overlapping := [][]Span{{{0, 9000}, {5000, 20_000}, {100, 200}}}
	r, _ := openTestRanges(t, newRangeServer(data), 32)
	if err := r.SetSpans(overlapping); err != nil {
		t.Fatal(err)
	}
	if err := readGroups(r, data, overlapping, 900); err != nil {
		t.Fatal(err)
	}

	r, _ = openTestRanges(t, newRangeServer(data), 32)
	if err := r.SetSpans([][]Span{{{0, 9000}, {20_000, 20_500}}, {{10_000, 19_000}}, {{30_000, 39_000}}}); err != nil {
		t.Fatal(err)
	}
	for _, at := range []Span{
		{30_000, 31_000},
		{4000, 5000},
		{0, 100},
		{100, 4000},
		{0, 10},
		{20_100, 20_400},
		{20_000, 20_500},
		{20_000, 20_500},
		{10_000, 11_000},
		{8000, 12_000},
		{49_000, 50_000},
		{0, 50_000},
	} {
		p := make([]byte, at.End-at.Start)
		if n, err := r.ReadAt(p, at.Start); n != len(p) || err != nil || !bytes.Equal(p, data[at.Start:at.End]) {
			t.Fatalf("ReadAt %d to %d: %d bytes, err %v, or they differ", at.Start, at.End, n, err)
		}
	}
}

func TestRangeReader_ReadAtTheEnd(t *testing.T) {
	data := testData(500)
	r, _ := openTestRanges(t, newRangeServer(data), 32)
	p := make([]byte, 50)
	if n, err := r.ReadAt(p, 480); n != 20 || !errors.Is(err, io.EOF) || !bytes.Equal(p[:20], data[480:]) {
		t.Errorf("ReadAt past the end: %d bytes, err %v; want 20 and io.EOF", n, err)
	}
	if n, err := r.ReadAt(p, 500); n != 0 || !errors.Is(err, io.EOF) {
		t.Errorf("ReadAt at the end: %d bytes, err %v; want io.EOF", n, err)
	}
	if _, err := r.ReadAt(p, -1); !errors.Is(err, errBadSpan) {
		t.Errorf("ReadAt(-1) err = %v, want %v", err, errBadSpan)
	}
	for _, s := range []Span{{-1, 5}, {10, 9}, {0, 501}} {
		if err := r.SetSpans([][]Span{{s}}); !errors.Is(err, errBadSpan) {
			t.Errorf("SetSpans(%v) err = %v, want %v", s, err, errBadSpan)
		}
	}
}

// An object no longer than the tail is one GET.
func TestRangeReader_SmallObject(t *testing.T) {
	data := testData(90)
	srv := newRangeServer(data)
	r, _ := openTestRanges(t, srv, 32)
	groups := [][]Span{{{0, 40}, {40, 90}}}
	if err := r.SetSpans(groups); err != nil {
		t.Fatal(err)
	}
	if err := readGroups(r, data, groups, 16); err != nil {
		t.Fatal(err)
	}
	if got := srv.gets(); len(got) != 1 || r.Size() != 90 {
		t.Errorf("GETs %v, size %d; want one GET and 90", got, r.Size())
	}
}

// faultBody breaks out's body after n bytes, in one of the ways a
// connection does.
func faultBody(kind string, out *s3.GetObjectOutput, n int64) {
	rest := io.LimitReader(out.Body, n)
	switch kind {
	case "reset":
		out.Body = io.NopCloser(io.MultiReader(rest, &errReader{err: errTransient}))
	case "cut":
		out.Body = io.NopCloser(rest)
	case "wrapped_eof":
		out.Body = io.NopCloser(io.MultiReader(rest, &errReader{err: fmt.Errorf("proxy: %w", io.EOF)}))
	}
}

// A body that breaks, again and again, resumes at the first byte not
// read, for the tail, a run in memory and a streamed span.
func TestRangeReader_ResumesABrokenBody(t *testing.T) {
	data := testData(50_000)
	groups := [][]Span{{{1000, 9000}, {20_000, 20_900}}}
	for _, kind := range []string{"reset", "cut", "wrapped_eof"} {
		t.Run(kind, func(t *testing.T) {
			srv := newRangeServer(data)
			srv.answer = func(_ int, _ string, out *s3.GetObjectOutput) error {
				if n := aws.ToInt64(out.ContentLength); n > 70 {
					faultBody(kind, out, n*2/3)
				}

				return nil
			}
			r, _ := openTestRanges(t, srv, 32)
			if err := r.SetSpans(groups); err != nil {
				t.Fatal(err)
			}
			if err := readGroups(r, data, groups, 333); err != nil {
				t.Fatal(err)
			}
			_, read := r.Requests()
			if want := int64(100 + 8000 + 900); read != want {
				t.Errorf("read %d bytes, want %d: a repeat must start where the body broke", read, want)
			}
		})
	}
}

// A body that never gives another byte fails after three attempts, with
// an error a Parquet reader can't take for the end of the column.
func TestRangeReader_PersistentFaultFails(t *testing.T) {
	data := testData(50_000)
	for _, span := range []Span{{1000, 9000}, {1000, 1500}} {
		for _, kind := range []string{"reset", "cut", "wrapped_eof"} {
			t.Run(fmt.Sprintf("%s/%d", kind, span.End-span.Start), func(t *testing.T) {
				srv := newRangeServer(data)
				srv.answer = func(get int, _ string, out *s3.GetObjectOutput) error {
					switch get {
					case 1:
					case 2:
						faultBody(kind, out, 400)
					default:
						faultBody(kind, out, 0)
					}

					return nil
				}
				r, _ := openTestRanges(t, srv, 32)
				if err := r.SetSpans([][]Span{{span}}); err != nil {
					t.Fatal(err)
				}
				_, err := r.ReadAt(make([]byte, 500), span.Start)
				if err == nil || errors.Is(err, io.EOF) {
					t.Fatalf("err = %v, want a failure that is not io.EOF", err)
				}
				// The tail, the first GET and two repeats: the first
				// failure followed progress, so it counts as the first miss.
				if got := srv.gets(); len(got) != 4 {
					t.Errorf("%d GETs, want 4: %v", len(got), got)
				}
			})
		}
	}
}

// A failed GET fails the read: the SDK has retried it by then. One that
// wraps io.EOF, as a closed connection's does, must not read as the end.
func TestRangeReader_FailedGETFails(t *testing.T) {
	data := testData(50_000)
	for name, getErr := range map[string]error{
		"throttled": errors.New("503 SlowDown"), //nolint:err113 // the server's answer
		"eof":       fmt.Errorf("Get: %w", io.EOF),
	} {
		t.Run(name, func(t *testing.T) {
			srv := newRangeServer(data)
			srv.answer = func(get int, _ string, _ *s3.GetObjectOutput) error {
				if get > 1 {
					return getErr
				}

				return nil
			}
			r, _ := openTestRanges(t, srv, 32)
			if err := r.SetSpans([][]Span{{{1000, 9000}, {20_000, 20_100}}}); err != nil {
				t.Fatal(err)
			}
			for _, at := range []int64{1000, 20_000, 40_000} {
				if _, err := r.ReadAt(make([]byte, 100), at); err == nil || errors.Is(err, io.EOF) {
					t.Errorf("ReadAt(%d) err = %v, want a failure that is not io.EOF", at, err)
				}
			}
		})
	}
}

// A response that isn't the bytes asked for of the object opened fails.
func TestRangeReader_WrongResponseFails(t *testing.T) {
	data := testData(50_000)
	for name, c := range map[string]struct {
		answer func(out *s3.GetObjectOutput)
		want   error
	}{
		"other_etag":  {func(out *s3.GetObjectOutput) { out.ETag = aws.String(`"e2"`) }, errObjectChanged},
		"no_etag":     {func(out *s3.GetObjectOutput) { out.ETag = nil }, errObjectChanged},
		"other_size":  {func(out *s3.GetObjectOutput) { out.ContentRange = aws.String("bytes 1000-8999/50001") }, errObjectChanged},
		"other_start": {func(out *s3.GetObjectOutput) { out.ContentRange = aws.String("bytes 1001-9000/50000") }, errPartRange},
		"short_range": {func(out *s3.GetObjectOutput) {
			out.ContentRange, out.ContentLength = aws.String("bytes 1000-8000/50000"), nil
		}, errPartRange},
		"whole_object": {func(out *s3.GetObjectOutput) { out.ContentRange, out.ContentLength = nil, aws.Int64(50_000) }, errPartRange},
		"no_range":     {func(out *s3.GetObjectOutput) { out.ContentRange, out.ContentLength = nil, nil }, errBadContentRange},
		"long_body":    {func(out *s3.GetObjectOutput) { out.Body = io.NopCloser(bytes.NewReader(testData(8001))) }, errPartRange},
		"bad_checksum": {func(out *s3.GetObjectOutput) {
			out.Body = io.NopCloser(io.MultiReader(io.LimitReader(out.Body, 8000), &errReader{err: errTransient}))
		}, errTransient},
	} {
		t.Run(name, func(t *testing.T) {
			srv := newRangeServer(data)
			srv.answer = func(get int, _ string, out *s3.GetObjectOutput) error {
				if get > 1 {
					c.answer(out)
				}

				return nil
			}
			r, _ := openTestRanges(t, srv, 32)
			if err := r.SetSpans([][]Span{{{1000, 9000}}}); err != nil {
				t.Fatal(err)
			}
			if _, err := r.ReadAt(make([]byte, 8000), 1000); !errors.Is(err, c.want) {
				t.Errorf("err = %v, want %v", err, c.want)
			}
		})
	}
}

// An object replaced while it is read fails, whether or not the server
// honours If-Match.
func TestRangeReader_ReplacedObjectFails(t *testing.T) {
	for _, noIfMatch := range []bool{false, true} {
		srv := newRangeServer(testData(50_000))
		srv.noIfMatch = noIfMatch
		r, _ := openTestRanges(t, srv, 32)
		srv.etag = `"e2"`
		want := errPrecondition
		if noIfMatch {
			want = errObjectChanged
		}
		if err := r.SetSpans([][]Span{{{1000, 9000}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := r.ReadAt(make([]byte, 10), 1000); !errors.Is(err, want) {
			t.Errorf("ignoring If-Match %v: err = %v, want %v", noIfMatch, err, want)
		}
	}
}

// The first GET's response is checked before its body is read, so a
// server that ignores Range can't put a whole object in memory.
func TestOpenRanges_BadTailFails(t *testing.T) {
	for name, c := range map[string]struct {
		answer func(out *s3.GetObjectOutput) error
		want   error
	}{
		"failed_get": {func(*s3.GetObjectOutput) error { return errTransient }, errTransient},
		"no_etag":    {func(out *s3.GetObjectOutput) error { out.ETag = nil; return nil }, errNoETag},
		"range_ignored": {func(out *s3.GetObjectOutput) error {
			out.ContentRange, out.ContentLength = nil, aws.Int64(5000)
			return nil
		}, errPartRange},
		"not_the_end": {func(out *s3.GetObjectOutput) error { out.ContentRange = aws.String("bytes 0-99/5000"); return nil }, errPartRange},
		"unreadable":  {func(out *s3.GetObjectOutput) error { out.ContentRange = aws.String("pages 1"); return nil }, errBadContentRange},
	} {
		t.Run(name, func(t *testing.T) {
			srv := newRangeServer(testData(5000))
			srv.answer = func(_ int, _ string, out *s3.GetObjectOutput) error { return c.answer(out) }
			if _, err := openRanges(t.Context(), newBoundedGets(srv, 4), testRangeSizes(), "bkt", "key"); !errors.Is(err, c.want) {
				t.Errorf("err = %v, want %v", err, c.want)
			}
			if n := srv.openBodies(); n != 0 {
				t.Errorf("%d bodies left open", n)
			}
		})
	}
}

// A reader whose file has more row groups than fit in the window asks
// for a bounded number of bytes ahead, and never waits for a GET slot.
func TestRangeReader_ReadAheadIsBounded(t *testing.T) {
	data := testData(400_000)
	groups := manyGroups(150, 2600, 900)
	sizes := testRangeSizes()
	for _, noSlot := range []bool{false, true} {
		t.Run(fmt.Sprintf("no_slot_%v", noSlot), func(t *testing.T) {
			r, gets := openTestRanges(t, newRangeServer(data), 64)
			if noSlot {
				for gets.tryAcquire() {
				}
				defer func() {
					for range cap(gets.slots) {
						gets.release()
					}
				}()
			}
			if err := r.SetSpans(groups); err != nil {
				t.Fatal(err)
			}
			for i, spans := range groups {
				if limit := sizes.window + sizes.buffer; r.ahead > limit {
					t.Fatalf("group %d: %d bytes requested ahead, want at most %d", i, r.ahead, limit)
				}
				if err := readGroups(r, data, [][]Span{spans}, 500); err != nil {
					t.Fatal(err)
				}
			}
			if r.ahead != 0 {
				t.Errorf("%d bytes counted ahead after the last read", r.ahead)
			}
		})
	}
}

// Unread files share the GET cap: they hold at most its slots.
func TestRangeReader_UnreadFilesShareTheCap(t *testing.T) {
	const slots = 3
	data := testData(50_000)
	srv := newRangeServer(data)
	gets := newBoundedGets(srv, slots)
	groups := [][]Span{{{1000, 9000}, {20_000, 29_000}}}
	readers := make([]*RangeReader, 0, 10)
	for range cap(readers) {
		r, err := openRanges(t.Context(), gets, testRangeSizes(), "bkt", "key")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		if err := r.SetSpans(groups); err != nil {
			t.Fatal(err)
		}
		readers = append(readers, r)
	}
	if n := srv.openBodies(); n > slots {
		t.Errorf("%d bodies open for files not read yet, want at most %d", n, slots)
	}
	for _, r := range slices.Backward(readers) {
		if err := readGroups(r, data, groups, 1000); err != nil {
			t.Fatal(err)
		}
		_ = r.Close()
	}
	if n := len(gets.slots); n != 0 {
		t.Errorf("%d slots held after every file was read", n)
	}
}

// Close while GETs are opening, or stalled in their bodies, ends them
// all and leaves no goroutine, body or slot.
func TestRangeReader_CloseEndsOpenGETs(t *testing.T) {
	data := testData(50_000)
	groups := [][]Span{{{1000, 9000}, {20_000, 20_900}, {30_000, 39_000}}}
	for i := range 50 {
		before := runtime.NumGoroutine()
		ctx, cancel := context.WithCancel(t.Context())
		srv := newRangeServer(data)
		srv.answer = func(get int, _ string, out *s3.GetObjectOutput) error {
			if get > 1 {
				time.Sleep(time.Duration(i%5) * 100 * time.Microsecond)
				out.Body = hangingBody{done: ctx.Done()}
			}

			return nil
		}
		gets := newBoundedGets(srv, 8)
		r, err := openRanges(ctx, gets, testRangeSizes(), "bkt", "key")
		if err != nil {
			t.Fatal(err)
		}
		if err := r.SetSpans(groups); err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(time.Duration(i%7)*50*time.Microsecond, cancel)
		if i%2 == 0 {
			if _, err := r.ReadAt(make([]byte, 100), 1000); !errors.Is(err, context.Canceled) {
				t.Errorf("ReadAt of a stalled body: err = %v, want context.Canceled", err)
			}
		}
		if err := errors.Join(r.Close(), r.Close()); err != nil {
			t.Fatal(err)
		}
		if _, err := r.ReadAt(make([]byte, 10), 49_990); !errors.Is(err, errStreamClosed) {
			t.Errorf("ReadAt after Close: err = %v, want %v", err, errStreamClosed)
		}
		if n, held := srv.openBodies(), len(gets.slots); n != 0 || held != 0 {
			t.Fatalf("after Close: %d bodies open, %d slots held", n, held)
		}
		cancel()
		waitGoroutines(t, before)
	}
}

// Over HTTP: the GETs reuse connections, each a TLS handshake saved on
// S3, and the SDK prints nothing.
func TestRangeReader_OverHTTP(t *testing.T) {
	data := testData(400_000)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Etag", `"e1"`)
		http.ServeContent(w, req, "", time.Time{}, bytes.NewReader(data))
	}))
	var conns atomic.Int64
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()
	var logged bytes.Buffer
	client := s3.New(s3.Options{
		Region: "us-east-1", Credentials: aws.AnonymousCredentials{}, BaseEndpoint: aws.String(srv.URL), UsePathStyle: true,
		Logger: logging.NewStandardLogger(&logged), ResponseChecksumValidation: aws.ResponseChecksumValidationWhenSupported,
	})
	r, err := openRanges(t.Context(), newBoundedGets(client, 4), testRangeSizes(), "bkt", "key")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	groups := manyGroups(30, 10_000, 5000)
	if err := r.SetSpans(groups); err != nil {
		t.Fatal(err)
	}
	if err := readGroups(r, data, groups, 700); err != nil {
		t.Fatal(err)
	}
	if gets, _ := r.Requests(); gets != 31 || conns.Load() > 8 {
		t.Errorf("%d GETs over %d connections, want 31 over at most 8", gets, conns.Load())
	}
	if logged.Len() != 0 {
		t.Errorf("the SDK logged: %s", logged.String())
	}
}
