package inventory

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// rowStore keeps the last row written per inventory.
type rowStore struct {
	rows map[ID]Info
	mu   sync.Mutex
}

func (s *rowStore) Upsert(_ context.Context, info Info) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows[info.ID] = info

	return nil
}

func (s *rowStore) Delete(_ context.Context, id ID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.rows, id)

	return nil
}

// Changes are persisted after c.mu is released, so two changes to one
// inventory can reach the store in either order. Whatever the order,
// the store must end up holding the newest change: an Unload staged
// before a Load but written after it left a loaded run persisted as
// not loaded, and a stale upsert after a Remove resurrected the row.
func TestCatalog_PersistKeepsNewestChange(t *testing.T) {
	const id ID = "src/inv/run"
	loaded := Info{ID: id, State: StateLoaded}
	notLoaded := Info{ID: id, State: StateNotLoaded}
	cases := []struct {
		name      string
		stage     func(c *Catalog) (older, newer pendingWrite)
		newerLast bool
		wantRow   bool
		wantState State
	}{
		{"newer upsert first", stageUpserts(notLoaded, loaded), false, true, StateLoaded},
		{"in order", stageUpserts(notLoaded, loaded), true, true, StateLoaded},
		{"newer delete first", stageUpsertThenDelete(loaded), false, false, ""},
		{"delete in order", stageUpsertThenDelete(loaded), true, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store := &rowStore{rows: map[ID]Info{}}
			c := NewCatalog(nil)
			defer c.Close()
			c.store = store

			older, newer := tc.stage(c)
			order := []pendingWrite{newer, older}
			if tc.newerLast {
				order = []pendingWrite{older, newer}
			}
			for _, w := range order {
				if err := c.persist(ctx, w); err != nil {
					t.Fatalf("persist seq %d: %v", w.seq, err)
				}
			}

			row, ok := store.rows[id]
			if ok != tc.wantRow || row.State != tc.wantState {
				t.Errorf("store row = %+v (present %v), want present %v state %q", row, ok, tc.wantRow, tc.wantState)
			}
		})
	}
}

func stageUpserts(older, newer Info) func(*Catalog) (pendingWrite, pendingWrite) {
	return func(c *Catalog) (pendingWrite, pendingWrite) {
		c.mu.Lock()
		defer c.mu.Unlock()

		return c.stageLocked(older), c.stageLocked(newer)
	}
}

func stageUpsertThenDelete(older Info) func(*Catalog) (pendingWrite, pendingWrite) {
	return func(c *Catalog) (pendingWrite, pendingWrite) {
		c.mu.Lock()
		defer c.mu.Unlock()

		return c.stageLocked(older), c.stageDeleteLocked(older.ID)
	}
}

var errStoreDown = errors.New("database is locked")

// flakyStore fails its first n writes.
type flakyStore struct {
	rowStore

	failures int
}

func (s *flakyStore) fail(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failures > 0 {
		s.failures--

		return errStoreDown
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("exec: %w", err)
	}

	return nil
}

func (s *flakyStore) Upsert(ctx context.Context, info Info) error {
	if err := s.fail(ctx); err != nil {
		return err
	}

	return s.rowStore.Upsert(ctx, info)
}

func (s *flakyStore) Delete(ctx context.Context, id ID) error {
	if err := s.fail(ctx); err != nil {
		return err
	}

	return s.rowStore.Delete(ctx, id)
}

func (s *flakyStore) row(id ID) (Info, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	info, ok := s.rows[id]

	return info, ok
}

func newFlakyCatalog(t *testing.T, failures int, retryEvery time.Duration) (*Catalog, *flakyStore) {
	t.Helper()
	store := &flakyStore{rowStore: rowStore{rows: map[ID]Info{}}, failures: failures}
	c := NewCatalog(nil)
	c.store = store
	c.saveRetryEvery = retryEvery
	t.Cleanup(func() { _ = c.Close() })

	return c, store
}

// A change whose write failed was marked saved, logged nowhere and never
// written: the store kept the old row until the run changed again.
func TestCatalog_FailedWriteIsRetried(t *testing.T) {
	const id ID = "src/inv/run"
	c, store := newFlakyCatalog(t, 3, time.Millisecond)
	if err := c.Register(t.Context(), id, "n", "p"); !errors.Is(err, errStoreDown) {
		t.Fatalf("Register = %v, want the store's error", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := store.row(id); ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the failed write was never retried")
}

// Close makes a last attempt, with each run's newest change.
func TestCatalog_CloseWritesWhatFailed(t *testing.T) {
	const kept, removed ID = "src/inv/kept", "src/inv/removed"
	c, store := newFlakyCatalog(t, 0, time.Hour)
	for _, id := range []ID{kept, removed} {
		if err := c.Register(t.Context(), id, "n", "p"); err != nil {
			t.Fatal(err)
		}
	}
	store.mu.Lock()
	store.failures = 3
	store.mu.Unlock()
	for _, bytes := range []uint64{1, 2} {
		if err := c.SetIndexBytes(t.Context(), kept, bytes); err == nil {
			t.Fatal("the write succeeded, want it to fail")
		}
	}
	if err := c.Remove(t.Context(), removed); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if got, _ := store.row(kept); got.IndexBytes != 2 {
		t.Errorf("stored size = %d, want the newest change, 2", got.IndexBytes)
	}
	if _, ok := store.row(removed); ok {
		t.Error("the removed run is still stored")
	}
}

// The state changed whether or not the caller still waits.
func TestCatalog_WritesAfterTheCallerGaveUp(t *testing.T) {
	const id ID = "src/inv/run"
	c, store := newFlakyCatalog(t, 0, time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.Register(ctx, id, "n", "p"); err != nil {
		t.Errorf("Register = %v", err)
	}
	if _, ok := store.row(id); !ok {
		t.Error("the registered run wasn't stored")
	}
}
