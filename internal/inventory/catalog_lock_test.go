package inventory_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
)

var errPrefixMissing = errors.New("prefix missing from index")

// waitUntil polls cond for up to 5s.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// A Load that starts while an unload still waits for a slow reader must
// build only once the old index is closed and its files are deleted: the
// unload otherwise deleted the files the new build had just published.
// Remove and a budget eviction free the same directory.
func TestCatalog_LoadWaitsForAPendingUnload(t *testing.T) {
	const id = "src/inv/run"
	frees := map[string]func(*inventory.Catalog) error{
		"unload": func(c *inventory.Catalog) error { return c.Unload(t.Context(), id) },
		"evict":  func(c *inventory.Catalog) error { return c.EvictForBudget(t.Context(), id) },
		"remove": func(c *inventory.Catalog) error { return c.Remove(t.Context(), id) },
	}
	for name, free := range frees {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			c := inventory.NewCatalog(nil)
			defer c.Close()
			dir := filepath.Join(t.TempDir(), "run")
			c.SetIndexRemover(func(inventory.ID) error { return os.RemoveAll(dir) })
			built := make(chan struct{}, 2)
			indexes := []string{buildKeysIndexDir(t, "a/x", "b/y"), buildKeysIndexDir(t, "a/x", "b/y")}
			build := func(context.Context, inventory.Info) (string, error) {
				built <- struct{}{}
				next := indexes[0]
				indexes = indexes[1:]

				return dir, os.Rename(next, dir)
			}
			load := func() error {
				if err := c.Register(ctx, id, "n", ""); err != nil && !errors.Is(err, inventory.ErrAlreadyExists) {
					return fmt.Errorf("register: %w", err)
				}

				return c.AutoLoad(ctx, id, build)
			}
			if err := load(); err != nil {
				t.Fatal(err)
			}
			<-built

			inReader, released := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(released) })
			defer release()
			readerDone := make(chan error, 1)
			go func() {
				readerDone <- c.WithIndex(id, func(*indexread.Index) error {
					close(inReader)
					<-released

					return nil
				})
			}()
			<-inReader

			freeDone, loadDone := make(chan error, 1), make(chan error, 1)
			go func() { freeDone <- free(c) }()
			waitUntil(t, name+" to start", func() bool {
				info, _ := c.Get(id)

				return info.State != inventory.StateLoaded
			})
			go func() { loadDone <- load() }()
			waitUntil(t, "the load to start", func() bool {
				info, _ := c.Get(id)

				return info.State.IsLoading() || info.State.IsLoaded()
			})
			select {
			case <-built:
				t.Error("the load built while the old index was still being freed")
			case <-time.After(50 * time.Millisecond):
			}
			release()
			for what, done := range map[string]chan error{"reader": readerDone, name: freeDone, "load": loadDone} {
				if err := <-done; err != nil {
					t.Fatalf("%s: %v", what, err)
				}
			}

			if _, err := os.Stat(filepath.Join(dir, "manifest.json")); err != nil {
				t.Errorf("the new index's files are gone: %v", err)
			}
			err := c.WithIndex(id, func(idx *indexread.Index) error {
				if _, ok := idx.StatsForPrefix("a/"); !ok {
					return errPrefixMissing
				}

				return nil
			})
			if err != nil {
				t.Fatalf("the newer load is unusable: %v", err)
			}
		})
	}
}

// blockingStore blocks every write until released.
type blockingStore struct {
	entered chan struct{}
	release chan struct{}
}

func (s *blockingStore) Upsert(context.Context, inventory.Info) error {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-s.release

	return nil
}

func (s *blockingStore) Delete(context.Context, inventory.ID) error { return nil }

// Persisting a state change must not hold the catalog lock: every query
// takes it, so a slow SQLite write stalled all reads.
func TestCatalog_ReadsDoNotWaitOnStoreWrites(t *testing.T) {
	ctx := t.Context()
	c := inventory.NewCatalog(nil)
	defer c.Close()
	const id = "src/inv/run"
	if err := c.Register(ctx, id, "n", "/unused"); err != nil {
		t.Fatal(err)
	}
	store := &blockingStore{entered: make(chan struct{}, 1), release: make(chan struct{})}
	c.SetMirrorForTest(store)
	defer close(store.release)

	go func() { _ = c.RecordAutoLoadFailure(ctx, id, "boom", time.Now(), time.Now()) }()
	<-store.entered

	read := make(chan struct{})
	go func() {
		_, _ = c.Get(id)
		_ = c.List()
		close(read)
	}()
	select {
	case <-read:
	case <-time.After(2 * time.Second):
		t.Fatal("Get/List blocked behind a store write")
	}
}
