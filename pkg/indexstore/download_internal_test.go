package indexstore

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// zeroObject answers every request with an object of that many zero bytes.
type zeroObject int64

func (n zeroObject) Do(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header: http.Header{
			"Etag":           {`"e1"`},
			"Content-Length": {strconv.FormatInt(int64(n), 10)},
		},
		ContentLength: int64(n),
		Body:          io.NopCloser(io.LimitReader(zeros{}, int64(n))),
		Request:       req,
	}, nil
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)

	return len(p), nil
}

// TestStoreDownload_MemoryIsBounded: a file goes to disk through small
// buffers. The server's memory budget has no share for a download.
func TestStoreDownload_MemoryIsBounded(t *testing.T) {
	const (
		size     = 64 << 20
		maxAlloc = 4 << 20
	)
	s := New(s3.New(s3.Options{
		Region:      "us-east-1",
		Credentials: aws.AnonymousCredentials{},
		HTTPClient:  zeroObject(size),
	}), "bkt")
	local := filepath.Join(t.TempDir(), "file")

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	err := s.download(t.Context(), "key", local)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(local); err != nil || info.Size() != size {
		t.Errorf("downloaded file: %v, %v; want %d bytes", info, err, size)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > maxAlloc {
		t.Errorf("a %d MiB download allocated %d KiB, want at most %d KiB", size>>20, got>>10, maxAlloc>>10)
	}
}
