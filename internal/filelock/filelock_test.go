package filelock_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/filelock"
)

func TestTry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lock")
	open := func() *os.File {
		t.Helper()
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })

		return f
	}
	first, second := open(), open()
	if locked, err := filelock.Try(first); err != nil || !locked {
		t.Fatalf("first = %v, %v; want the lock", locked, err)
	}
	if locked, err := filelock.Try(second); err != nil || locked {
		t.Errorf("second = %v, %v; want it refused", locked, err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if locked, err := filelock.Try(second); err != nil || !locked {
		t.Errorf("after the first closed = %v, %v; want the lock", locked, err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := filelock.Try(second); err == nil {
		t.Error("locked a closed file")
	}
}
