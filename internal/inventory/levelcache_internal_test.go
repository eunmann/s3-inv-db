package inventory

import (
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testEntryBytes = 4 * LevelCacheMinChildren

func testEntry(children int) *levelEntry {
	return &levelEntry{order: make([]uint32, children), children: children, bytes: int64(children) * 4}
}

// TestLevelCache_ConcurrentMissComputesOnce: requests for one level
// that arrive while it is being computed wait for that computation.
func TestLevelCache_ConcurrentMissComputesOnce(t *testing.T) {
	c := NewLevelCache(64 << 20)
	var calls atomic.Int32
	release := make(chan struct{})
	compute := func() (*levelEntry, error) {
		calls.Add(1)
		<-release

		return testEntry(LevelCacheMinChildren), nil
	}
	key := levelKey{sortBy: "size"}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			e, err := c.level(key, compute)
			if err != nil || len(e.order) != LevelCacheMinChildren {
				t.Errorf("got %+v, %v", e, err)
			}
		})
	}
	time.Sleep(50 * time.Millisecond) // let every request reach the cache
	close(release)
	wg.Wait()
	if n := calls.Load(); n != 1 {
		t.Fatalf("computed %d times, want 1", n)
	}
	if _, err := c.level(key, compute); err != nil || calls.Load() != 1 {
		t.Fatal("a cached level was computed again")
	}
}

// TestLevelCache_BrowsePromotesOnSecondView: the first view only marks
// a level, the second orders and keeps it, later views reuse it.
func TestLevelCache_BrowsePromotesOnSecondView(t *testing.T) {
	c := NewLevelCache(64 << 20)
	var calls int
	compute := func() []uint32 {
		calls++

		return make([]uint32, LevelCacheMinChildren)
	}
	key := levelKey{sortBy: "size"}
	for view, want := range []struct {
		ok    bool
		calls int
	}{{false, 0}, {true, 1}, {true, 1}} {
		_, ok := c.browseOrder(key, LevelCacheMinChildren, compute)
		if ok != want.ok || calls != want.calls {
			t.Fatalf("view %d: ok %v after %d computations, want %v after %d", view, ok, calls, want.ok, want.calls)
		}
	}
	if _, ok := c.browseOrder(levelKey{sortBy: "objects"}, LevelCacheMinChildren-1, compute); ok {
		t.Fatal("a level below the threshold was cached")
	}
}

// TestLevelCache_EvictsLeastRecentlyUsed: over budget, the level used
// longest ago goes first.
func TestLevelCache_EvictsLeastRecentlyUsed(t *testing.T) {
	const entry = levelEntryOverhead + testEntryBytes
	c := NewLevelCache(2*entry + entry/2)
	k1, k2, k3 := levelKey{sortBy: "1"}, levelKey{sortBy: "2"}, levelKey{sortBy: "3"}
	var calls int
	view := func(k levelKey) {
		t.Helper()
		if _, err := c.level(k, func() (*levelEntry, error) {
			calls++

			return testEntry(LevelCacheMinChildren), nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range []levelKey{k1, k2, k1, k3} {
		view(k)
	}
	if calls != 3 {
		t.Fatalf("computed %d times, want 3", calls)
	}
	view(k1) // still cached: used after k2
	if calls != 3 {
		t.Fatal("k1 was evicted; the least recently used was k2")
	}
	view(k2)
	if calls != 4 {
		t.Fatal("k2 was not evicted")
	}
	if c.Bytes() > c.maxBytes {
		t.Fatalf("holds %d bytes, budget %d", c.Bytes(), c.maxBytes)
	}
}

// TestLevelCache_SmallLevelsNotKept: levels below the threshold
// are computed every time.
func TestLevelCache_SmallLevelsNotKept(t *testing.T) {
	c := NewLevelCache(64 << 20)
	var calls int
	for range 3 {
		if _, err := c.level(levelKey{}, func() (*levelEntry, error) {
			calls++

			return testEntry(10), nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 3 || c.Bytes() != 0 {
		t.Fatalf("calls %d bytes %d, want 3 and 0", calls, c.Bytes())
	}
}

// TestLevelCache_FailuresNotKept: every view of a level that can't be
// read says so, the views that waited for the first one included.
func TestLevelCache_FailuresNotKept(t *testing.T) {
	c := NewLevelCache(64 << 20)
	errRead := io.ErrUnexpectedEOF
	release := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := c.level(levelKey{}, func() (*levelEntry, error) {
				<-release

				return nil, errRead
			}); !errors.Is(err, errRead) {
				t.Errorf("err = %v, want %v", err, errRead)
			}
		})
	}
	time.Sleep(20 * time.Millisecond) // let every request reach the cache
	close(release)
	wg.Wait()
	if c.Bytes() != 0 {
		t.Errorf("a failure was kept: %d bytes", c.Bytes())
	}
}
