// Package budget tracks index disk usage against a configurable cap
// and reserves bytes for in-flight loads.
package budget

import (
	"errors"
	"fmt"
	"slices"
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
	holds    map[string]hold
	used     UsedFunc
	capBytes uint64
	headroom uint64
	reserved uint64
	mu       sync.Mutex
}

// UsedFunc reports the bytes of every index currently held but those of
// the runs in except.
type UsedFunc func(except map[inventory.ID]bool) uint64

// hold is one load's reservation. Until released, the runs it covers
// count at its bytes only, even once the load's index is in place or a
// claimed run is gone.
type hold struct {
	run    inventory.ID
	claims []inventory.ID
	bytes  uint64
}

// Claim is the runs a load evicts once built, and their size.
type Claim struct {
	Runs  []inventory.ID
	Bytes uint64
}

// New constructs a Tracker; a nil used means nothing is held. Zero cap
// disables the budget —
// Reserve becomes a no-op and Available reports 0.
func New(capBytes, headroomBytes uint64, used UsedFunc) *Tracker {
	if headroomBytes > capBytes {
		headroomBytes = capBytes
	}
	if used == nil {
		used = func(map[inventory.ID]bool) uint64 { return 0 }
	}

	return &Tracker{
		capBytes: capBytes,
		headroom: headroomBytes,
		used:     used,
		holds:    make(map[string]hold),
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
	return t.capBytes - min(t.capBytes, t.committedLocked()+t.headroom)
}

// committedLocked is the bytes held and reserved. Caller holds t.mu.
func (t *Tracker) committedLocked() uint64 {
	covered := make(map[inventory.ID]bool, len(t.holds))
	for _, h := range t.holds {
		covered[h.run] = true
		for _, id := range h.claims {
			covered[id] = true
		}
	}

	return t.used(covered) + t.reserved
}

// Short returns how far the held indexes and reservations reach into the
// headroom or past it. Zero with no cap.
func (t *Tracker) Short() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.capBytes == 0 {
		return 0
	}
	committed := t.committedLocked() + t.headroom

	return committed - min(committed, t.capBytes)
}

// Over returns how far the held indexes and reservations exceed the
// cap, headroom aside: the headroom is there for loads that outgrow
// their estimate. Zero when within the cap or with no cap.
func (t *Tracker) Over() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	committed := t.committedLocked()
	if t.capBytes == 0 || committed <= t.capBytes {
		return 0
	}

	return committed - t.capBytes
}

// Reserve holds `bytes` against the cap for a load of run that evicts
// claim once built: their disk is its to use, and all of it stays held,
// so the runs still fit if the load fails. Must be paired with Release.
func (t *Tracker) Reserve(token string, run inventory.ID, bytes uint64, claim Claim) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.capBytes == 0 {
		return nil
	}
	if _, exists := t.holds[token]; exists {
		return fmt.Errorf("%w: %q", ErrReservationActive, token)
	}
	h := hold{run: run, claims: claim.Runs, bytes: max(bytes, claim.Bytes)}
	t.holds[token] = h
	if bytes > t.availableLocked() {
		delete(t.holds, token)

		return ErrOverBudget
	}
	t.reserved += h.bytes
	// A claimed run loaded anew is this load's: it counts again.
	for other, o := range t.holds {
		if other != token && slices.Contains(o.claims, run) {
			o.claims = slices.DeleteFunc(slices.Clone(o.claims), func(id inventory.ID) bool { return id == run })
			t.holds[other] = o
		}
	}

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
}
