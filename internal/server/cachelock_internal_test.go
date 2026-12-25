package server

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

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

// A build the previous server died in counts as a failed load and backs
// off, so a build that runs the server out of memory doesn't take it down
// at every start. A shutdown, even one cut short, costs nothing and lets
// runs held back try again.
func TestBootstrap_CountsABuildThatKilledTheServer(t *testing.T) {
	const building, held inventory.ID = "src/inv/2026-01-03", "src/inv/2026-01-02"
	// Loaded by hand: nothing loads them by itself again, so they don't back off.
	const old, unloaded inventory.ID = "src/inv/2026-01-01", "src/other/2026-01-01"
	for _, tc := range []struct {
		name    string
		stop    func(shutdown context.CancelFunc, cleanup func(), lockPath string)
		crashed bool
	}{
		{"killed", func(_ context.CancelFunc, cleanup func(), lockPath string) {
			before := readFile(t, lockPath)
			cleanup() // a dead process writes nothing more
			if err := os.WriteFile(lockPath, before, 0o600); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"killed while shutting down", func(shutdown context.CancelFunc, cleanup func(), lockPath string) {
			before := readFile(t, lockPath)
			shutdown()
			deadline := time.Now().Add(5 * time.Second)
			for bytes.Equal(readFile(t, lockPath), before) && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			marked := readFile(t, lockPath)
			cleanup()
			if err := os.WriteFile(lockPath, marked, 0o600); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"stopped", func(_ context.CancelFunc, cleanup func(), _ string) { cleanup() }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := RuntimeOptions{Addr: ":0", CacheDir: t.TempDir(), MaxIndexDisk: 1 << 30, AutoLoadRetentionDefault: 2, Logger: zerolog.Nop()}
			ctx, shutdown := context.WithCancel(t.Context())
			defer shutdown()
			first, cleanup, err := Bootstrap(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			wait := time.Now().Add(20 * time.Hour)
			for _, info := range []inventory.Info{
				{ID: building, State: inventory.StateLoading},
				{ID: old, State: inventory.StateLoading},
				{ID: unloaded, State: inventory.StateLoading, UserUnloadedAt: time.Now()},
				{ID: held, State: inventory.StateError, Error: "boom", AutoLoadFailureCount: 9, AutoLoadBackoffUntil: wait, LastAutoLoadFailedAt: time.Now()},
			} {
				if err := first.invStore.Upsert(t.Context(), info); err != nil {
					t.Fatal(err)
				}
			}
			tc.stop(shutdown, cleanup, filepath.Join(opts.CacheDir, cacheLockFile))

			second, cleanup, err := Bootstrap(t.Context(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanup()
			got, _ := second.manager.Get(building)
			if got.State != inventory.StateError {
				t.Errorf("interrupted run is %s, want error", got.State)
			}
			if counted, backsOff := got.AutoLoadFailureCount == 1, got.AutoLoadBackoffUntil.After(time.Now()); counted != tc.crashed || backsOff != tc.crashed {
				t.Errorf("interrupted run: %d failures, backoff until %v; want counted %v", got.AutoLoadFailureCount, got.AutoLoadBackoffUntil, tc.crashed)
			}
			for _, id := range []inventory.ID{old, unloaded} {
				if got, _ := second.manager.Get(id); got.State != inventory.StateError || got.AutoLoadFailureCount != 0 {
					t.Errorf("%s = %s with %d failed auto-loads, want error with none", id, got.State, got.AutoLoadFailureCount)
				}
			}
			other, _ := second.manager.Get(held)
			if stillHeld := other.AutoLoadBackoffUntil.After(time.Now()); stillHeld != tc.crashed {
				t.Errorf("other run held back = %v, want %v", stillHeld, tc.crashed)
			}
		})
	}
}

// A start that fails doesn't make the next one forget the crash.
func TestBootstrap_FailedStartKeepsTheCrash(t *testing.T) {
	opts := RuntimeOptions{Addr: ":0", CacheDir: t.TempDir(), Logger: zerolog.Nop()}
	lockPath := filepath.Join(opts.CacheDir, cacheLockFile)
	if err := os.WriteFile(lockPath, []byte(markRunning), 0o600); err != nil {
		t.Fatal(err)
	}
	bad := opts
	bad.BasePath = "no leading slash"
	if _, _, err := Bootstrap(t.Context(), bad); err == nil {
		t.Fatal("Bootstrap with a bad base path succeeded")
	}
	if got := string(readFile(t, lockPath)); got != markRunning {
		t.Errorf("mark = %q, want %q", got, markRunning)
	}
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	return data
}
