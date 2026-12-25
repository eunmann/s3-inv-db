package s3fetch

import (
	"bytes"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestDownloaderConfigFor(t *testing.T) {
	for _, c := range []struct {
		procs, wantConc, wantGETs int
	}{
		{1, 4, 32},
		{4, 4, 32},
		{8, 8, 32},
		{12, 12, 48},
		{16, 16, 64},
		{64, 16, 256},
		{128, 16, 256},
	} {
		cfg := downloaderConfigFor(c.procs)
		if cfg.Concurrency != c.wantConc || cfg.MaxInFlightGETs != c.wantGETs {
			t.Errorf("procs %d: Concurrency %d, MaxInFlightGETs %d; want %d, %d",
				c.procs, cfg.Concurrency, cfg.MaxInFlightGETs, c.wantConc, c.wantGETs)
		}
		if cfg.PartSize != 16*1024*1024 {
			t.Errorf("procs %d: PartSize = %d, want 16MB", c.procs, cfg.PartSize)
		}
	}
}

// TestDefaultDownloaderConfigFollowsGOMAXPROCS: a container CPU quota
// lowers GOMAXPROCS but not NumCPU. 8 and 9 sit inside both clamps, so
// picking the one that isn't NumCPU makes a NumCPU-sized config differ.
func TestDefaultDownloaderConfigFollowsGOMAXPROCS(t *testing.T) {
	procs := 8
	if runtime.NumCPU() == procs {
		procs = 9
	}
	prev := runtime.GOMAXPROCS(procs)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	if got, want := DefaultDownloaderConfig(), downloaderConfigFor(procs); got != want {
		t.Errorf("DefaultDownloaderConfig() = %+v with GOMAXPROCS %d, want %+v", got, procs, want)
	}
}

func TestDownloadedObject(t *testing.T) {
	tmpDir := t.TempDir()
	testPath := filepath.Join(tmpDir, "test.bin")

	testData := make([]byte, 1024*1024)
	if _, err := rand.Read(testData); err != nil {
		t.Fatalf("generate random data: %v", err)
	}

	if err := os.WriteFile(testPath, testData, 0o600); err != nil {
		t.Fatalf("write test file: %v", err)
	}

	t.Run("Read", func(t *testing.T) {
		f, err := os.Open(testPath)
		if err != nil {
			t.Fatalf("open file: %v", err)
		}

		reader := &DownloadedObject{file: f, path: testPath}

		buf := make([]byte, 4096)
		var read []byte
		for {
			n, err := reader.Read(buf)
			if n > 0 {
				read = append(read, buf[:n]...)
			}
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("read: %v", err)
			}
		}

		if !bytes.Equal(read, testData) {
			t.Error("read data doesn't match original")
		}

		if err := reader.Close(); err != nil {
			t.Errorf("close: %v", err)
		}

		if _, err := os.Stat(testPath); !os.IsNotExist(err) {
			t.Error("file should have been deleted on close")
		}
		if err := reader.Close(); err != nil {
			t.Errorf("second close: %v, want a no-op", err)
		}
	})

	if err := os.WriteFile(testPath, testData, 0o600); err != nil {
		t.Fatalf("write test file: %v", err)
	}

	t.Run("ReadAt", func(t *testing.T) {
		f, err := os.Open(testPath)
		if err != nil {
			t.Fatalf("open file: %v", err)
		}

		reader := &DownloadedObject{file: f, path: testPath}
		defer reader.Close()

		offsets := []int64{0, 1000, 50000, 512000}
		for _, off := range offsets {
			buf := make([]byte, 1000)
			n, err := reader.ReadAt(buf, off)
			if err != nil && !errors.Is(err, io.EOF) {
				t.Errorf("ReadAt(%d): %v", off, err)

				continue
			}
			if n > 0 && !bytes.Equal(buf[:n], testData[off:off+int64(n)]) {
				t.Errorf("ReadAt(%d): data mismatch", off)
			}
		}
	})

	if err := os.WriteFile(testPath, testData, 0o600); err != nil {
		t.Fatalf("write test file: %v", err)
	}

	t.Run("Size", func(t *testing.T) {
		f, err := os.Open(testPath)
		if err != nil {
			t.Fatalf("open file: %v", err)
		}

		reader := &DownloadedObject{file: f, path: testPath}
		defer reader.Close()

		size, err := reader.Size()
		if err != nil {
			t.Errorf("Size: %v", err)
		}
		if size != int64(len(testData)) {
			t.Errorf("Size = %d, want %d", size, len(testData))
		}
	})
}

// TestDownloadedObject_CloseRemoveErrorPropagates ensures Close returns
// the os.Remove error rather than swallowing it. We trip os.Remove by
// pointing path at a non-existent file after closing the FD.
func TestDownloadedObject_CloseRemoveErrorPropagates(t *testing.T) {
	tmp := t.TempDir()
	realPath := filepath.Join(tmp, "real.bin")
	if err := os.WriteFile(realPath, []byte("x"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	f, err := os.Open(realPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	// path points at a sibling that doesn't exist, so os.Remove fails.
	missing := filepath.Join(tmp, "missing.bin")
	d := &DownloadedObject{file: f, path: missing}

	err = d.Close()
	if err == nil {
		t.Fatal("Close: expected error from missing remove, got nil")
	}
	if !os.IsNotExist(errors.Unwrap(err)) && !strings.Contains(err.Error(), "remove temp file") {
		t.Errorf("Close error = %v, want a remove-temp-file error", err)
	}
}

func TestDownloaderConfig_Defaults(t *testing.T) {
	tests := []struct {
		name     string
		cfg      DownloaderConfig
		wantConc int
		wantPart int64
	}{
		{
			name:     "all zero",
			cfg:      DownloaderConfig{},
			wantConc: DefaultDownloaderConfig().Concurrency,
			wantPart: DefaultDownloaderConfig().PartSize,
		},
		{
			name:     "custom concurrency",
			cfg:      DownloaderConfig{Concurrency: 8},
			wantConc: 8,
			wantPart: DefaultDownloaderConfig().PartSize,
		},
		{
			name:     "custom part size",
			cfg:      DownloaderConfig{PartSize: 32 * 1024 * 1024},
			wantConc: DefaultDownloaderConfig().Concurrency,
			wantPart: 32 * 1024 * 1024,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := tt.cfg
			if cfg.Concurrency <= 0 {
				cfg.Concurrency = DefaultDownloaderConfig().Concurrency
			}
			if cfg.PartSize <= 0 {
				cfg.PartSize = DefaultDownloaderConfig().PartSize
			}

			if cfg.Concurrency != tt.wantConc {
				t.Errorf("Concurrency = %d, want %d", cfg.Concurrency, tt.wantConc)
			}
			if cfg.PartSize != tt.wantPart {
				t.Errorf("PartSize = %d, want %d", cfg.PartSize, tt.wantPart)
			}
		})
	}
}

func TestDownloadResult(t *testing.T) {
	result := DownloadResult{
		BytesDownloaded: 1024 * 1024 * 10,
		Concurrency:     8,
		PartSize:        16 * 1024 * 1024,
	}

	if result.BytesDownloaded != 10*1024*1024 {
		t.Errorf("BytesDownloaded = %d, want 10MB", result.BytesDownloaded)
	}
	if result.Concurrency != 8 {
		t.Errorf("Concurrency = %d, want 8", result.Concurrency)
	}
	if result.PartSize != 16*1024*1024 {
		t.Errorf("PartSize = %d, want 16MB", result.PartSize)
	}
}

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

// TestDownloadToReader_MemoryIsBounded: a download goes to its temp file
// through small buffers. Builds run many at once, and the memory limit's
// budget has no share for them.
func TestDownloadToReader_MemoryIsBounded(t *testing.T) {
	const (
		size     = 64 << 20
		maxAlloc = 4 << 20
	)
	d := NewDownloader(s3.New(s3.Options{
		Region:      "us-east-1",
		Credentials: aws.AnonymousCredentials{},
		HTTPClient:  zeroObject(size),
	}), DefaultDownloaderConfig())

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	obj, result, err := d.DownloadToReader(t.Context(), "bkt", "key", t.TempDir())
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatalf("DownloadToReader: %v", err)
	}
	defer obj.Close()

	if result.BytesDownloaded != size {
		t.Errorf("BytesDownloaded = %d, want %d", result.BytesDownloaded, size)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > maxAlloc {
		t.Errorf("a %d MiB download allocated %d KiB, want at most %d KiB", size>>20, got>>10, maxAlloc>>10)
	}
}

// TestDownloaderIntegration requires AWS credentials and is skipped in CI.
// To run: go test -run TestDownloaderIntegration -v.
func TestDownloaderIntegration(t *testing.T) {
	if os.Getenv("AWS_INTEGRATION_TEST") == "" {
		t.Skip("skipping integration test; set AWS_INTEGRATION_TEST=1 to run")
	}

	ctx := t.Context()
	client, err := NewClient(ctx)
	if err != nil {
		t.Fatalf("create client: %v", err)
	}

	bucket := os.Getenv("AWS_TEST_BUCKET")
	key := os.Getenv("AWS_TEST_KEY")
	if bucket == "" || key == "" {
		t.Skip("AWS_TEST_BUCKET and AWS_TEST_KEY required for integration test")
	}

	reader, result, err := client.DownloadObject(ctx, bucket, key)
	if err != nil {
		t.Fatalf("download object: %v", err)
	}
	defer reader.Close()

	t.Logf("Downloaded %d bytes in %v (concurrency=%d, partSize=%d)",
		result.BytesDownloaded, result.Duration, result.Concurrency, result.PartSize)

	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read content: %v", err)
	}

	if int64(len(data)) != result.BytesDownloaded {
		t.Errorf("read %d bytes, but download reported %d", len(data), result.BytesDownloaded)
	}
}
