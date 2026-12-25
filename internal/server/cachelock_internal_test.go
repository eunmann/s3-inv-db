package server

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/rs/zerolog"
)

// A second server on a cache directory in use is refused before it
// touches the state the first one keeps there; once the first is gone the
// directory is free, whatever it left behind.
func TestBootstrap_RefusesACacheDirInUse(t *testing.T) {
	ctx := t.Context()
	opts := RuntimeOptions{Addr: ":0", CacheDir: t.TempDir(), Logger: zerolog.Nop()}
	first, cleanup, err := Bootstrap(ctx, opts)
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			cleanup()
		}
	}()
	if err := first.manager.Register(ctx, "src/inv/run", "n", "p"); err != nil {
		t.Fatal(err)
	}
	if err := first.jobStore.Upsert(ctx, jobs.Job{ID: "j", InventoryID: inventory.ID("src/inv/run"), Kind: jobs.KindBuild, State: jobs.StateRunning}); err != nil {
		t.Fatal(err)
	}

	if _, _, err := Bootstrap(ctx, opts); !errors.Is(err, ErrCacheDirInUse) {
		t.Errorf("second Bootstrap = %v, want ErrCacheDirInUse", err)
	}
	if j, err := first.jobStore.Get(ctx, "j"); err != nil || j.State != jobs.StateRunning {
		t.Errorf("the first server's job is %s (%v), want running", j.State, err)
	}

	cleanup()
	closed = true
	if _, err := os.Stat(filepath.Join(opts.CacheDir, cacheLockFile)); err != nil {
		t.Errorf("lock file: %v", err)
	}
	_, cleanup2, err := Bootstrap(ctx, opts)
	if err != nil {
		t.Fatalf("Bootstrap after the first server stopped: %v", err)
	}
	cleanup2()
}
