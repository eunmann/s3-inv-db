// Package budget tracks index disk usage against a configurable cap
// and reserves bytes for in-flight loads.
package budget

import (
	"errors"
	"fmt"
	"sync"

	"github.com/eunmann/s3-inv-db/internal/inventory"
)

// ErrOverBudget is returned by Reserve when the requested bytes won't fit.
var ErrOverBudget = errors.New("over disk budget")

// ErrReservationActive is returned by Reserve when the caller's token
// is already tracking an in-flight reservation.
var ErrReservationActive = errors.New("reservation already active")

// Tracker is the thread-safe budget accounting primitive. It holds
// reservations for in-flight loads; the bytes already on disk come from
// the used function, derived from the catalog on every call, so there is
// no second counter to drift out of step with what is actually loaded.
type Tracker struct {
	holds map[string]hold
	// byRun is what holds reserve per run. Passed to used, so a run
	// loaded but not yet settled isn't counted twice.
	byRun    map[inventory.ID]uint64
	used     UsedFunc
	capBytes uint64
	headroom uint64
	reserved uint64
	mu       sync.Mutex
}

// UsedFunc reports the bytes of every index currently held, less, for
// each run in reserved, the bytes reserved for it.
type UsedFunc func(reserved map[inventory.ID]uint64) uint64

// hold is one load's reservation.
type hold struct {
	run   inventory.ID
	bytes uint64
}

// New constructs a Tracker; a nil used means nothing is held. Zero cap
// disables the budget —
// Reserve becomes a no-op and Available reports 0.
func New(capBytes, headroomBytes uint64, used UsedFunc) *Tracker {
	if headroomBytes > capBytes {
		headroomBytes = capBytes
	}
	if used == nil {
		used = func(map[inventory.ID]uint64) uint64 { return 0 }
	}

	return &Tracker{
		capBytes: capBytes,
		headroom: headroomBytes,
		used:     used,
		holds:    make(map[string]hold),
		byRun:    make(map[inventory.ID]uint64),
	}
}

// Cap returns the configured byte cap. Set once in New and never
// mutated; safe to read without the tracker mutex.
func (t *Tracker) Cap() uint64 { return t.capBytes }

// Headroom returns the configured headroom. Set once in New and never
// mutated; safe to read without the tracker mutex.
func (t *Tracker) Headroom() uint64 { return t.headroom }

// Used returns the bytes of every index currently held.
func (t *Tracker) Used() uint64 {
	return t.used(nil)
}

func (t *Tracker) Reserved() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.reserved
}

// Available returns Cap - Used - Reserved - Headroom, clamped at 0.
func (t *Tracker) Available() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.availableLocked()
}

func (t *Tracker) availableLocked() uint64 {
	committed := t.used(t.byRun) + t.reserved + t.headroom
	if committed >= t.capBytes {
		return 0
	}

	return t.capBytes - committed
}

// Over returns how far the held indexes and reservations exceed the
// cap, headroom aside: the headroom is there for loads that outgrow
// their estimate. Zero when within the cap or with no cap.
func (t *Tracker) Over() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	committed := t.used(t.byRun) + t.reserved
	if t.capBytes == 0 || committed <= t.capBytes {
		return 0
	}

	return committed - t.capBytes
}

// Reserve holds `bytes` against the cap for a load of run. Must be paired
// with Release.
func (t *Tracker) Reserve(token string, run inventory.ID, bytes uint64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.capBytes == 0 || bytes == 0 {
		return nil
	}
	if _, exists := t.holds[token]; exists {
		return fmt.Errorf("%w: %q", ErrReservationActive, token)
	}
	if bytes > t.availableLocked() {
		return ErrOverBudget
	}
	t.holds[token] = hold{run: run, bytes: bytes}
	t.reserved += bytes
	t.byRun[run] += bytes

	return nil
}

// Release drops a Reserve hold. No-op on an unknown token.
func (t *Tracker) Release(token string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h, ok := t.holds[token]
	if !ok {
		return
	}
	delete(t.holds, token)
	t.reserved -= h.bytes
	t.byRun[h.run] -= h.bytes
	if t.byRun[h.run] == 0 {
		delete(t.byRun, h.run)
	}
}
