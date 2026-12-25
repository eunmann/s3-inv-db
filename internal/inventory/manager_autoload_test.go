package inventory_test

import (
	"context"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
)

func TestManagerRecordAutoLoadFailure(t *testing.T) {
	m := inventory.NewCatalog(nil)
	const id = "src/inv/run1"
	if err := m.Register(t.Context(), id, "n", "p"); err != nil {
		t.Fatal(err)
	}
	failedAt := time.Now()
	retry := failedAt.Add(5 * time.Minute)
	if err := m.RecordAutoLoadFailure(t.Context(), id, "boom", failedAt, retry); err != nil {
		t.Fatalf("RecordAutoLoadFailure: %v", err)
	}
	info, _ := m.Get(id)
	if info.AutoLoadFailureCount != 1 {
		t.Errorf("count = %d, want 1", info.AutoLoadFailureCount)
	}
	if info.Error != "boom" {
		t.Errorf("Error = %q, want boom", info.Error)
	}
	if !info.AutoLoadBackoffUntil.Equal(retry) {
		t.Errorf("BackoffUntil = %v, want %v", info.AutoLoadBackoffUntil, retry)
	}
	if !info.LastAutoLoadFailedAt.Equal(failedAt) {
		t.Errorf("LastAutoLoadFailedAt = %v, want %v", info.LastAutoLoadFailedAt, failedAt)
	}

	// Subsequent failure increments, not doubles.
	if err := m.RecordAutoLoadFailure(t.Context(), id, "again", failedAt, retry); err != nil {
		t.Fatalf("second RecordAutoLoadFailure: %v", err)
	}
	if info, _ := m.Get(id); info.AutoLoadFailureCount != 2 {
		t.Errorf("count after 2nd failure = %d, want 2", info.AutoLoadFailureCount)
	}
}

func TestManagerTouchAccessed_InMemoryOnly(t *testing.T) {
	m := inventory.NewCatalog(nil)
	const id = "src/inv/run1"
	if err := m.Register(t.Context(), id, "n", "p"); err != nil {
		t.Fatal(err)
	}
	before, _ := m.Get(id)
	if !before.LastAccessedAt.IsZero() {
		t.Fatal("LastAccessedAt should start zero")
	}
	m.TouchAccessed(id)
	after, _ := m.Get(id)
	if after.LastAccessedAt.IsZero() {
		t.Error("LastAccessedAt should be set after TouchAccessed")
	}
	// Unknown id is a no-op, not a panic.
	m.TouchAccessed("nope")
}

func TestManagerEvictForBudget_PreservesUserUnloadedAt(t *testing.T) {
	// EvictForBudget must NOT stamp UserUnloadedAt — it represents
	// budget eviction, not user intent. The auto-loader is free to
	// reload the run later if a newer one appears.
	m := inventory.NewCatalog(nil)
	const id = "src/inv/run1"
	if err := m.Hydrate(t.Context(), inventory.Info{
		ID:         id,
		Name:       "n",
		Path:       "p",
		State:      inventory.StateNotLoaded,
		IndexBytes: 1024,
	}, ""); err != nil {
		t.Fatal(err)
	}
	// EvictForBudget on a non-loaded inventory returns ErrInvalidState,
	// which is the documented behaviour — callers (loadgate) ignore it.
	err := m.EvictForBudget(t.Context(), id)
	if err == nil {
		t.Fatal("EvictForBudget on non-loaded inventory should error")
	}
	info, _ := m.Get(id)
	if !info.UserUnloadedAt.IsZero() {
		t.Errorf("EvictForBudget set UserUnloadedAt=%v; budget eviction must not stamp it", info.UserUnloadedAt)
	}
}

// Retract undoes the manual intent its refused load recorded: the run
// keeps the pin and user-unload mark it had before LoadWith.
func TestManagerRetract_RestoresPreLoadIntent(t *testing.T) {
	indexDir := buildMinimalIndex(t)
	build := func(context.Context, inventory.Info) (string, error) { return indexDir, nil }
	unloadedAt := time.Unix(1_700_000_000, 0)
	for _, pinned := range []bool{false, true} {
		m := inventory.NewCatalog(nil)
		const id = "src/inv/run1"
		if err := m.Hydrate(t.Context(), inventory.Info{
			ID:             id,
			Name:           "n",
			Path:           "p",
			State:          inventory.StateNotLoaded,
			Pinned:         pinned,
			UserUnloadedAt: unloadedAt,
		}, ""); err != nil {
			t.Fatal(err)
		}
		if err := m.LoadWith(t.Context(), id, build); err != nil {
			t.Fatalf("LoadWith: %v", err)
		}
		if err := m.Retract(t.Context(), id); err != nil {
			t.Fatalf("Retract: %v", err)
		}
		info, _ := m.Get(id)
		if info.Pinned != pinned {
			t.Errorf("pinned before load %v: Pinned after Retract = %v", pinned, info.Pinned)
		}
		if !info.UserUnloadedAt.Equal(unloadedAt) {
			t.Errorf("pinned before load %v: UserUnloadedAt after Retract = %v, want %v", pinned, info.UserUnloadedAt, unloadedAt)
		}
		m.Close()
	}
}

// A run that loads after failing is a sign that what broke it is over, so
// the others backing off may try again. One that never failed says nothing.
func TestCatalog_RecoveredLoadEndsOtherBackoffs(t *testing.T) {
	dir := buildKeysIndexDir(t, "a/x")
	for _, tc := range []struct {
		name     string
		failures int
		wantHeld bool
	}{{"recovered", 1, false}, {"never failed", 0, true}} {
		t.Run(tc.name, func(t *testing.T) {
			m := inventory.NewCatalog(nil)
			t.Cleanup(func() { _ = m.Close() })
			const loads, held inventory.ID = "a/inv/run", "b/inv/run"
			for _, id := range []inventory.ID{loads, held} {
				if err := m.Register(t.Context(), id, "n", dir); err != nil {
					t.Fatal(err)
				}
			}
			until := time.Now().Add(time.Hour)
			fail := func(id inventory.ID) {
				if err := m.RecordAutoLoadFailure(t.Context(), id, "boom", time.Now(), until); err != nil {
					t.Fatal(err)
				}
			}
			fail(held)
			for range tc.failures {
				fail(loads)
			}
			// By hand, whatever its own backoff.
			if err := m.Load(t.Context(), loads); err != nil {
				t.Fatal(err)
			}
			got, _ := m.Get(held)
			if stillHeld := got.AutoLoadBackoffUntil.After(time.Now()); stillHeld != tc.wantHeld || got.AutoLoadFailureCount != 1 {
				t.Errorf("held back = %v after %d failures, want %v after 1", stillHeld, got.AutoLoadFailureCount, tc.wantHeld)
			}
		})
	}
}
