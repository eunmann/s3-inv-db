package budget_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/budget"
	"github.com/eunmann/s3-inv-db/internal/inventory"
)

// fixedUsed reports a constant number of loaded bytes.
func fixedUsed(n uint64) budget.UsedFunc {
	return func(map[inventory.ID]bool) uint64 { return n }
}

// Used and Available follow the used function on every call: there is no
// cached counter to drift when indexes load, unload or get evicted.
func TestTracker_UsedFollowsSource(t *testing.T) {
	var loaded uint64 = 200
	tr := budget.New(1000, 0, func(map[inventory.ID]bool) uint64 { return loaded })
	if got := tr.Available(); got != 800 {
		t.Fatalf("Available = %d, want 800", got)
	}
	loaded = 700
	if got, avail := tr.Used(), tr.Available(); got != 700 || avail != 300 {
		t.Errorf("Used/Available = %d/%d, want 700/300", got, avail)
	}
}

// Over counts held indexes and reservations past the cap, not into the
// headroom, and nothing without a cap.
func TestTracker_Over(t *testing.T) {
	var loaded uint64 = 500
	tr := budget.New(1000, 300, func(map[inventory.ID]bool) uint64 { return loaded })
	if err := tr.Reserve("load", "src/inv/run", 150, budget.Claim{}); err != nil {
		t.Fatal(err)
	}
	loaded = 800
	if got := tr.Over(); got != 0 {
		t.Errorf("Over into the headroom = %d, want 0 (headroom is for overshoot)", got)
	}
	loaded = 1100
	if got := tr.Over(); got != 250 {
		t.Errorf("Over = %d, want 250", got)
	}
	if got := budget.New(0, 0, fixedUsed(5000)).Over(); got != 0 {
		t.Errorf("Over with no cap = %d, want 0", got)
	}
}

func TestTracker_ReserveRelease(t *testing.T) {
	tr := budget.New(1000, 0, fixedUsed(0))
	if err := tr.Reserve("load-1", "src/inv/run", 400, budget.Claim{}); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if got := tr.Reserved(); got != 400 {
		t.Errorf("Reserved = %d, want 400", got)
	}
	if got := tr.Available(); got != 600 {
		t.Errorf("Available = %d, want 600", got)
	}
	tr.Release("load-1")
	if got := tr.Reserved(); got != 0 {
		t.Errorf("Reserved after release = %d, want 0", got)
	}
}

func TestTracker_OverBudget(t *testing.T) {
	tr := budget.New(1000, 0, fixedUsed(800))
	if err := tr.Reserve("load-1", "src/inv/run", 300, budget.Claim{}); !errors.Is(err, budget.ErrOverBudget) {
		t.Errorf("Reserve over budget = %v, want budget.ErrOverBudget", err)
	}
}

func TestTracker_HeadroomShrinksAvailable(t *testing.T) {
	tr := budget.New(1000, 200, fixedUsed(0))
	if got := tr.Available(); got != 800 {
		t.Errorf("Available with 200 headroom = %d, want 800", got)
	}
	if err := tr.Reserve("ok", "src/inv/run", 800, budget.Claim{}); err != nil {
		t.Errorf("Reserve up to Available should succeed, got %v", err)
	}
	if err := tr.Reserve("eats-headroom", "src/inv/run", 1, budget.Claim{}); !errors.Is(err, budget.ErrOverBudget) {
		t.Errorf("Reserve past headroom must fail, got %v", err)
	}
}

func TestTracker_ZeroCapPassesThrough(t *testing.T) {
	// No --max-index-disk: the tracker becomes a no-op so manual
	// loads aren't blocked by an unconfigured budget.
	tr := budget.New(0, 0, fixedUsed(0))
	if err := tr.Reserve("anything", "src/inv/run", 1, budget.Claim{}); err != nil {
		t.Errorf("Zero-cap tracker should pass reservations through, got %v", err)
	}
	tr.Release("anything")
	if got := tr.Reserved(); got != 0 {
		t.Errorf("Reserved bytes should remain 0 with zero cap, got %d", got)
	}
}

func TestTracker_DuplicateReservationErrors(t *testing.T) {
	tr := budget.New(1000, 0, fixedUsed(0))
	if err := tr.Reserve("dup", "src/inv/run", 100, budget.Claim{}); err != nil {
		t.Fatalf("first Reserve: %v", err)
	}
	if err := tr.Reserve("dup", "src/inv/run", 100, budget.Claim{}); err == nil {
		t.Error("duplicate Reserve must error")
	}
}

func TestTracker_ReleaseUnknownTokenIsNoOp(t *testing.T) {
	tr := budget.New(1000, 0, fixedUsed(0))
	tr.Release("not-a-thing") // must not panic
	if got := tr.Reserved(); got != 0 {
		t.Errorf("Reserved should remain 0, got %d", got)
	}
}

// A run loaded but not yet settled counts at its reservation, even one
// of nothing.
func TestTracker_CountsARunBeingSettledOnce(t *testing.T) {
	const run, size = inventory.ID("src/inv/run"), 100
	for _, reserve := range []uint64{120, 80, 0} {
		var indexBytes uint64
		tr := budget.New(1000, 0, func(except map[inventory.ID]bool) uint64 {
			if except[run] {
				return 0
			}

			return indexBytes
		})
		if err := tr.Reserve("load", run, reserve, budget.Claim{}); err != nil {
			t.Fatal(err)
		}
		indexBytes = size
		if got := tr.Available(); got != 1000-reserve {
			t.Errorf("reserved %d, loaded at %d: Available = %d, want %d", reserve, size, got, 1000-reserve)
		}
		tr.Release("load")
		if got := tr.Available(); got != 1000-size {
			t.Errorf("after Release: Available = %d, want %d", got, 1000-size)
		}
	}
}

// Short counts the headroom, Over doesn't.
func TestTracker_Short(t *testing.T) {
	for _, tc := range []struct{ capBytes, used, short, over uint64 }{
		{1000, 700, 0, 0}, {1000, 850, 50, 0}, {1000, 1100, 300, 100}, {0, 500, 0, 0},
	} {
		tr := budget.New(tc.capBytes, 200, fixedUsed(tc.used))
		if short, over := tr.Short(), tr.Over(); short != tc.short || over != tc.over {
			t.Errorf("cap %d, used %d: Short = %d, Over = %d; want %d, %d", tc.capBytes, tc.used, short, over, tc.short, tc.over)
		}
	}
}

// A claimed run's disk stays the claimer's when the run goes early, and
// what it leaves over is no one else's.
func TestTracker_ReserveClaim(t *testing.T) {
	const victim = inventory.ID("src/inv/old")
	for _, tc := range []struct{ bytes, available uint64 }{{150, 50}, {40, 100}} {
		held := map[inventory.ID]uint64{victim: 100, "src/inv/other": 800}
		tr := budget.New(1000, 0, func(except map[inventory.ID]bool) uint64 {
			var used uint64
			for id, n := range held {
				if !except[id] {
					used += n
				}
			}

			return used
		})
		if err := tr.Reserve("big", "src/inv/new", 201, budget.Claim{Runs: []inventory.ID{victim}, Bytes: 100}); !errors.Is(err, budget.ErrOverBudget) {
			t.Fatalf("Reserve past the claim = %v, want ErrOverBudget", err)
		}
		if err := tr.Reserve("load", "src/inv/new", tc.bytes, budget.Claim{Runs: []inventory.ID{victim}, Bytes: 100}); err != nil {
			t.Fatal(err)
		}
		for _, when := range []string{"held", "gone"} {
			if got := tr.Available(); got != tc.available {
				t.Errorf("reserved %d, victim %s: Available = %d, want %d", tc.bytes, when, got, tc.available)
			}
			delete(held, victim)
		}
	}
}

// A claimed run loaded anew counts again, beside the claim.
func TestTracker_ClaimedRunLoadedAnewCounts(t *testing.T) {
	const old = inventory.ID("src/inv/old")
	held := map[inventory.ID]uint64{old: 100}
	tr := budget.New(300, 0, func(except map[inventory.ID]bool) uint64 {
		if except[old] {
			return 0
		}

		return held[old]
	})
	if err := tr.Reserve("claimer", "src/inv/new", 100, budget.Claim{Runs: []inventory.ID{old}, Bytes: 100}); err != nil {
		t.Fatal(err)
	}
	held[old] = 0 // unloaded
	if err := tr.Reserve("anew", old, 100, budget.Claim{}); err != nil {
		t.Fatal(err)
	}
	held[old] = 100
	tr.Release("anew")
	if got := tr.Available(); got != 100 {
		t.Errorf("Available = %d, want 100: the run and the claim both count", got)
	}
	tr.Release("claimer")
	if got := tr.Available(); got != 200 {
		t.Errorf("Available once the claimer ended = %d, want 200", got)
	}
}

func TestMeasureDir(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.bin"), make([]byte, 1024), 0o600); err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(root, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "b.bin"), make([]byte, 512), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := inventory.MeasureDir(t.Context(), root)
	if err != nil {
		t.Fatalf("MeasureDir: %v", err)
	}
	if got != 1536 {
		t.Errorf("MeasureDir = %d, want 1536", got)
	}
}

func TestMeasureDir_MissingPathIsZero(t *testing.T) {
	got, err := inventory.MeasureDir(t.Context(), "/definitely/does/not/exist")
	if err != nil {
		t.Fatalf("MeasureDir on missing path: %v", err)
	}
	if got != 0 {
		t.Errorf("expected 0 bytes, got %d", got)
	}
}
