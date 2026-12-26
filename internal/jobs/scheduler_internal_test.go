package jobs

import (
	"context"
	"testing"
)

// A queued job cancelled just as its turn comes never starts its work,
// and passes its slot on.
func TestScheduler_CancelledAsItsTurnComes(t *testing.T) {
	s := NewScheduler(nil, NewBus(0))
	for range 64 {
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(nil)
		s.mu.Lock()
		start := s.enqueueLocked()
		s.mu.Unlock()
		s.run(ctx, cancel, Job{ID: "j", InventoryID: "src/inv1", State: StateQueued}, func(context.Context, func(Update)) error {
			t.Error("a cancelled job started its work")

			return nil
		}, start)
		if s.running != 0 {
			t.Fatalf("%d slots held after the job", s.running)
		}
	}
}
