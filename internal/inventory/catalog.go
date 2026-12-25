package inventory

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexread"
	"github.com/eunmann/s3-inv-db/pkg/logging"
	"github.com/rs/zerolog"
)

// ErrNotFound is returned when an inventory is not found.
var ErrNotFound = errors.New("inventory not found")

// ErrAlreadyExists is returned when attempting to register an inventory that already exists.
var ErrAlreadyExists = errors.New("inventory already exists")

// ErrNotLoaded is returned when attempting to query an inventory that is not loaded.
var ErrNotLoaded = errors.New("inventory not loaded")

// ErrInvalidState is returned when attempting an invalid state transition.
var ErrInvalidState = errors.New("invalid state for operation")

// managedInventory wraps an inventory with its index. The per-inventory
// mu protects the index pointer's lifecycle: readers (WithIndex) hold a
// read lock for the duration of their fn so Unload/Remove/Close cannot
// unmap the underlying mmap files mid-read.
type managedInventory struct {
	info             Info
	index            *indexread.Index
	lastAccessedNano atomic.Int64
	// prefaultBytes is how much of the catalog's prefault budget this
	// inventory's index took; it counts while the index is open or
	// loading. Guarded by Catalog.mu.
	prefaultBytes uint64
	// preLoad is the manual intent (pin, user-unload mark) the run had
	// before its latest load put its index in place, which Retract puts
	// back. Guarded by Catalog.mu.
	preLoad loadIntent
	mu      sync.RWMutex
}

// loadIntent is the part of Info a manual load overwrites.
type loadIntent struct {
	pinned         bool
	userUnloadedAt time.Time
}

// mirrorStore is the persistence sink Catalog mirrors state transitions
// to. Defaulted to a no-op so callers that don't need durable storage
// (tests, transient operations) can use Catalog directly without nil
// checks at every mirror site.
type mirrorStore interface {
	Upsert(ctx context.Context, info Info) error
	Delete(ctx context.Context, id ID) error
}

type noopMirrorStore struct{}

func (noopMirrorStore) Upsert(context.Context, Info) error { return nil }
func (noopMirrorStore) Delete(context.Context, ID) error   { return nil }

// Catalog manages multiple inventories with thread-safe access.
// Persistence is mirrored to a Store when one is attached via SetStore;
// otherwise mirror calls are silently dropped.
type Catalog struct {
	inventories map[ID]*managedInventory
	store       mirrorStore
	mu          sync.RWMutex
	// seq numbers every state change, under mu, in the order it
	// happened. Changes are persisted after mu is released (readers
	// never wait on SQLite); persisted[id] holds the newest seq written
	// for an inventory so an older snapshot that loses the race to
	// persistMu is dropped instead of overwriting a newer one.
	seq       uint64
	persistMu sync.Mutex
	persisted map[ID]uint64
	// unsaved holds each inventory's newest change whose write failed,
	// until saveRetry or Close writes it. Guarded by persistMu, as are
	// saveRetry and closed.
	unsaved        map[ID]pendingWrite
	saveRetry      *time.Timer
	saveRetryEvery time.Duration
	closed         bool
	// prefaultLimit bounds the bytes of the indexes the catalog
	// prefaults together (planPrefaultLocked).
	prefaultLimit uint64
	// prefault reads an index's files into the page cache
	// (format.Prefault; tests observe it).
	prefault func(dir string, m *format.Manifest) error
	// restored lists the indexes Hydrate opened without prefaulting;
	// PrefaultRestored warms them. Guarded by mu.
	restored []restoredIndex
	// onChange, when set, is told about every state change persist
	// writes, after the write (SetOnChange).
	onChange atomic.Pointer[func(ID)]
	// removeIndex deletes a run's on-disk index (SetIndexRemover).
	removeIndex func(ID) error
	// freeing holds, for each run whose index is being closed and
	// deleted, a channel closed when that is done; a load of the run
	// waits for it before it builds. Guarded by mu.
	freeing map[ID]chan struct{}
}

// SetIndexRemover registers fn to delete a run's on-disk index after the
// catalog closed it: on unload, evict, retract and remove. It never runs
// while the same run builds. Call it before the catalog is shared.
func (c *Catalog) SetIndexRemover(fn func(ID) error) { c.removeIndex = fn }

// SetOnChange registers fn to be called with an inventory's ID after
// each of its state changes is persisted: register, load, unload,
// evict, remove. The callback runs on the changing goroutine, without the
// catalog's locks held, so it must not block.
func (c *Catalog) SetOnChange(fn func(ID)) {
	c.onChange.Store(&fn)
}

// restoredIndex is one index Hydrate opened and planned to prefault.
type restoredIndex struct {
	inv      *managedInventory
	index    *indexread.Index
	dir      string
	manifest *format.Manifest
}

// defaultSaveRetryEvery spaces the retries of failed store writes.
const defaultSaveRetryEvery = 5 * time.Second

// pendingWrite is one state change to persist, stamped with its
// position in the catalog's mutation order.
type pendingWrite struct {
	info   Info
	seq    uint64
	delete bool
}

// NewCatalog wires a persistence sink. A nil store is replaced with a
// no-op so tests don't need a SQLite handle. After construction every
// state transition (Register, Load, Unload, Remove, Hydrate) is
// mirrored to the store.
func NewCatalog(store *Store) *Catalog {
	c := &Catalog{
		inventories:   make(map[ID]*managedInventory),
		store:         noopMirrorStore{},
		persisted:     make(map[ID]uint64),
		unsaved:       make(map[ID]pendingWrite),
		freeing:       make(map[ID]chan struct{}),
		prefaultLimit: prefaultLimit(),
		prefault:      format.Prefault,

		saveRetryEvery: defaultSaveRetryEvery,
	}
	if store != nil {
		c.store = store
	}

	return c
}

// AttachStoreForTest swaps the persistence sink. Test-only seam: a
// Catalog is constructed nil-store via tests that pre-build state,
// then late-wired to an invStore shared with peer dependencies (jobs).
// Production wires via the constructor — never call this
// from non-test code. The mutex makes the swap safe against concurrent
// reads, but the function only exists so the test suite can keep its
// pre-build-then-attach pattern.
func (c *Catalog) AttachStoreForTest(s *Store) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s == nil {
		c.store = noopMirrorStore{}

		return
	}
	c.store = s
}

// SetPrefaultForTest replaces how the catalog reads an index into the
// page cache, so tests outside the package can observe which indexes
// are prefaulted. Test-only seam; never call it from non-test code.
func (c *Catalog) SetPrefaultForTest(prefault func(dir string, m *format.Manifest) error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.prefault = prefault
}

// stageLocked records a state change for persistence. Caller holds c.mu.
func (c *Catalog) stageLocked(info Info) pendingWrite {
	c.seq++

	return pendingWrite{info: info, seq: c.seq}
}

// stageDeleteLocked records a removal for persistence. Caller holds c.mu.
func (c *Catalog) stageDeleteLocked(id ID) pendingWrite {
	c.seq++

	return pendingWrite{info: Info{ID: id}, seq: c.seq, delete: true}
}

// persist writes w to the store unless a newer change to the same
// inventory already reached it. Called without c.mu held.
func (c *Catalog) persist(ctx context.Context, w pendingWrite) error {
	err := c.write(ctx, w)
	if fn := c.onChange.Load(); fn != nil {
		(*fn)(w.info.ID)
	}

	return err
}

// write logs a failure and keeps the change for a retry, so callers with
// nobody to tell may drop the error.
func (c *Catalog) write(ctx context.Context, w pendingWrite) error {
	c.persistMu.Lock()
	defer c.persistMu.Unlock()
	id := w.info.ID
	if w.seq <= max(c.persisted[id], c.unsaved[id].seq) {
		return nil
	}
	err := c.saveLocked(ctx, w)
	if err != nil {
		c.unsaved[id] = w
		c.scheduleSaveLocked(context.WithoutCancel(ctx))
	}

	return err
}

// saveLocked writes w. The change has happened, so the caller giving up
// doesn't stop the write. Caller holds persistMu.
func (c *Catalog) saveLocked(ctx context.Context, w pendingWrite) error {
	ctx = context.WithoutCancel(ctx)
	id := w.info.ID
	save := c.mirror
	if w.delete {
		save = func(ctx context.Context, info Info) error { return c.mirrorDelete(ctx, info.ID) }
	}
	if err := save(ctx, w.info); err != nil {
		logging.L().Error().Err(err).Stringer("id", id).Str("state", string(w.info.State)).Bool("delete", w.delete).
			Msg("save run state; will retry")

		return err
	}
	c.persisted[id] = w.seq
	delete(c.unsaved, id)

	return nil
}

// scheduleSaveLocked arms the retry of the unsaved changes. Caller holds
// persistMu.
func (c *Catalog) scheduleSaveLocked(ctx context.Context) {
	if c.saveRetry != nil || c.closed {
		return
	}
	c.saveRetry = time.AfterFunc(c.saveRetryEvery, func() {
		c.persistMu.Lock()
		defer c.persistMu.Unlock()
		c.saveRetry = nil
		if c.closed {
			return
		}
		c.saveUnsavedLocked(ctx)
		if len(c.unsaved) > 0 {
			c.scheduleSaveLocked(ctx)
		}
	})
}

// saveUnsavedLocked retries every unsaved change once. Caller holds
// persistMu.
func (c *Catalog) saveUnsavedLocked(ctx context.Context) {
	for id := range c.unsaved {
		_ = c.saveLocked(ctx, c.unsaved[id]) // logged; stays unsaved
	}
}

// stopSaving makes a last attempt at the unsaved changes and ends the
// retries, as the store may close next.
func (c *Catalog) stopSaving() {
	c.persistMu.Lock()
	defer c.persistMu.Unlock()
	c.closed = true
	if c.saveRetry != nil {
		c.saveRetry.Stop()
	}
	c.saveUnsavedLocked(context.Background())
}

func (c *Catalog) mirror(ctx context.Context, info Info) error {
	if err := c.store.Upsert(ctx, info); err != nil {
		return fmt.Errorf("mirror to store: %w", err)
	}

	return nil
}

func (c *Catalog) mirrorDelete(ctx context.Context, id ID) error {
	if err := c.store.Delete(ctx, id); err != nil && !errors.Is(err, ErrStoreNotFound) {
		return fmt.Errorf("mirror delete: %w", err)
	}

	return nil
}

// Register adds a new inventory in pending state.
func (c *Catalog) Register(ctx context.Context, id ID, name, path string) error {
	c.mu.Lock()
	if _, exists := c.inventories[id]; exists {
		c.mu.Unlock()

		return ErrAlreadyExists
	}

	info := Info{ID: id, Name: name, Path: path, State: StateNotLoaded}
	c.inventories[id] = &managedInventory{info: info}
	w := c.stageLocked(info)
	c.mu.Unlock()

	return c.persist(ctx, w)
}

// BuildFunc is the contract a Catalog uses to materialise an on-disk index
// before opening it. The returned path must be a directory acceptable to
// indexread.Open. Implementations should be safe to call without holding
// the Catalog's lock — Load drops it during the build.
type BuildFunc func(ctx context.Context, info Info) (indexDir string, err error)

// openLocalPath is the default BuildFunc: it treats inv.Path as a local
// directory and returns it unmodified.
func openLocalPath(_ context.Context, info Info) (string, error) {
	return info.Path, nil
}

// Load builds (if needed) and opens the inventory index, using the
// default BuildFunc (interpret Path as a local directory). Once the
// index is in place it marks the run as Pinned so it's protected from
// auto-eviction.
func (c *Catalog) Load(ctx context.Context, id ID) error {
	return c.LoadWith(ctx, id, openLocalPath)
}

// LoadWith calls build outside the manager lock to materialise an
// on-disk index, then opens it. Once the index is in place it marks the
// run as Pinned (manual intent) and clears any prior UserUnloadedAt
// sentinel. The intent lands with the index, not before it, so a load
// that fails, is cancelled or is cut off by a restart leaves the run's
// pin and user-unload mark as they were.
func (c *Catalog) LoadWith(ctx context.Context, id ID, build BuildFunc) error {
	return c.loadInternal(ctx, id, build, true /* pin */)
}

// AutoLoad performs a load on behalf of the background auto-loader.
// Identical to LoadWith except the inventory is not pinned, so future
// auto-eviction may unload it when retention or budget demands.
func (c *Catalog) AutoLoad(ctx context.Context, id ID, build BuildFunc) error {
	return c.loadInternal(ctx, id, build, false /* pin */)
}

func (c *Catalog) loadInternal(ctx context.Context, id ID, build BuildFunc, pin bool) error {
	c.mu.Lock()
	inv, exists := c.inventories[id]
	if !exists {
		c.mu.Unlock()

		return ErrNotFound
	}
	if !inv.info.State.CanLoad() {
		c.mu.Unlock()

		return fmt.Errorf("%w: cannot load from state %s", ErrInvalidState, inv.info.State)
	}
	inv.info.State = StateLoading
	inv.info.Error = ""
	// LoadDuration belongs to the most recent successful load. Clear it
	// on entry to StateLoading so a build that fails leaves the field
	// at zero rather than carrying a previous run's value through Error
	// state into JSON API responses.
	inv.info.LoadDuration = 0
	inv.prefaultBytes = 0
	loadStartedAt := time.Now()
	snapshot := inv.info
	freed := c.freeing[id]
	w := c.stageLocked(inv.info)
	c.mu.Unlock()
	_ = c.persist(ctx, w)

	// Materialise the on-disk index outside the lock (can take a while).
	var indexDir string
	buildErr := waitFreed(ctx, freed)
	if buildErr == nil {
		indexDir, buildErr = build(ctx, snapshot)
	}
	var idx *indexread.Index
	var openErr error
	if buildErr == nil {
		var m *format.Manifest
		c.mu.Lock()
		if cur, ok := c.inventories[id]; ok && cur == inv {
			m = c.planPrefaultLocked(inv, indexDir)
		}
		c.mu.Unlock()
		idx, openErr = c.openServed(indexDir, m)
	}

	var bytes uint64
	if openErr == nil && buildErr == nil && ctx.Err() == nil {
		bytes, _ = measureIndexDir(indexDir) //nolint:contextcheck // measureIndexDir intentionally uses background ctx; see its godoc
	}

	c.mu.Lock()
	w, err := c.finishLoadLocked(ctx, id, idx, buildErr, openErr, bytes, loadStartedAt, pin)
	var unheld []pendingWrite
	if err == nil && snapshot.AutoLoadFailureCount > 0 {
		// What broke this run's loads may have broken others'.
		unheld = c.endBackoffsLocked()
	}
	c.mu.Unlock()
	if w.seq != 0 {
		_ = c.persist(ctx, w)
	}
	for i := range unheld {
		_ = c.persist(ctx, unheld[i])
	}

	return err
}

// EndBackoffs lets every run held back by failed auto-loads try again. A
// run that fails again waits from about where it left off.
func (c *Catalog) EndBackoffs(ctx context.Context) {
	c.mu.Lock()
	unheld := c.endBackoffsLocked()
	c.mu.Unlock()
	for i := range unheld {
		_ = c.persist(ctx, unheld[i])
	}
}

// endBackoffsLocked returns the changes to persist. Caller holds c.mu.
func (c *Catalog) endBackoffsLocked() []pendingWrite {
	now := time.Now()
	var changed []pendingWrite
	for _, inv := range c.inventories {
		if inv.info.AutoLoadBackoffUntil.After(now) {
			inv.info.AutoLoadBackoffUntil = now
			changed = append(changed, c.stageLocked(inv.info))
		}
	}

	return changed
}

// waitFreed returns once freed is closed; a nil freed is already free.
func waitFreed(ctx context.Context, freed <-chan struct{}) error {
	if freed == nil {
		return nil
	}
	select {
	case <-freed:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait for the previous index's removal: %w", ctx.Err())
	}
}

// finishLoadLocked records a load's outcome, applying a manual load's
// pin only once its index is in place. Caller holds c.mu.
func (c *Catalog) finishLoadLocked(ctx context.Context, id ID, idx *indexread.Index, buildErr, openErr error, bytes uint64, loadStartedAt time.Time, pin bool) (pendingWrite, error) {
	inv, exists := c.inventories[id]
	if !exists {
		if idx != nil {
			idx.Close()
		}

		return pendingWrite{}, ErrNotFound
	}

	switch {
	case ctx.Err() != nil || errors.Is(buildErr, context.Canceled):
		// Cancelled (by the user, or by shutdown): nothing went wrong
		// with the run, so it is simply not loaded, not in error. The
		// job records the cancellation.
		if idx != nil {
			idx.Close()
		}
		inv.info.State = StateNotLoaded
		inv.info.Error = ""

		return c.stageLocked(inv.info), fmt.Errorf("load cancelled: %w", context.Canceled)
	case buildErr != nil:
		inv.info.State = StateError
		inv.info.Error = buildErr.Error()

		return c.stageLocked(inv.info), fmt.Errorf("build index: %w", buildErr)
	case openErr != nil:
		inv.info.State = StateError
		inv.info.Error = openErr.Error()

		return c.stageLocked(inv.info), fmt.Errorf("open index: %w", openErr)
	}

	// No reader can hold this inventory's index: state was StateLoading,
	// and every write to inv.index happens under c.mu.
	inv.index = idx
	inv.info.State = StateLoaded
	inv.info.NodeCount = idx.Count()
	inv.info.MaxDepth = idx.MaxDepth()
	inv.info.HasTierData = idx.HasTierData()
	inv.info.Totals = totalsOf(idx)
	inv.info.LoadedAt = time.Now()
	inv.info.LastAccessedAt = inv.info.LoadedAt
	inv.lastAccessedNano.Store(inv.info.LoadedAt.UnixNano())
	inv.info.IndexBytes = bytes
	inv.info.AutoLoadFailureCount = 0
	inv.info.AutoLoadBackoffUntil = time.Time{}
	inv.info.LoadDuration = inv.info.LoadedAt.Sub(loadStartedAt)
	inv.preLoad = loadIntent{pinned: inv.info.Pinned, userUnloadedAt: inv.info.UserUnloadedAt}
	if pin {
		inv.info.Pinned = true
		inv.info.UserUnloadedAt = time.Time{}
	}

	return c.stageLocked(inv.info), nil
}

// MeasureDir returns the cumulative byte size of an index by reading
// manifest.json — the build process records each file's size there,
// so we avoid a directory walk in the common case. Falls back to a
// walk when the manifest is missing or unreadable (covers indexes
// built by older code that didn't list every file). Honors ctx during
// the walk fallback so a slow filesystem can be cancelled.
func MeasureDir(ctx context.Context, dir string) (uint64, error) {
	if dir == "" {
		return 0, nil
	}
	if _, err := os.Stat(dir); err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}

		return 0, fmt.Errorf("stat %s: %w", dir, err)
	}
	if manifest, err := format.ReadManifest(dir); err == nil && len(manifest.Files) > 0 {
		return manifest.TotalBytes(), nil
	}
	// Manifest missing or empty — fall back to a filesystem walk. Logged at
	// info so operators notice if it happens on the steady-state path
	// (expected only for indexes built before the manifest size record landed).
	logging.L().Info().Str("dir", dir).Msg("MeasureDir: manifest missing, falling back to walk")
	var total uint64
	err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return fmt.Errorf("walk entry: %w", err)
		}
		if ctx.Err() != nil {
			return fmt.Errorf("walk cancelled: %w", ctx.Err())
		}
		if d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return fmt.Errorf("stat entry: %w", err)
		}
		total += uint64(info.Size())

		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("walk %s: %w", dir, err)
	}

	return total, nil
}

// measureIndexDir is the no-ctx convenience wrapper for in-flight
// catalog operations that already hold the catalog lock — they want
// the size now, not a cancellable walk.
//

func measureIndexDir(dir string) (uint64, error) {
	return MeasureDir(context.Background(), dir)
}

// Unload closes an inventory index and deletes its files. Used
// for explicit user-driven unloads: stamps UserUnloadedAt so the
// auto-loader treats it as deliberately removed, and clears the pin.
// It blocks until any in-flight WithIndex reader on this inventory has
// returned.
func (c *Catalog) Unload(ctx context.Context, id ID) error {
	return c.unloadInternal(ctx, id, unloadByUser)
}

// ErrPinned is returned by EvictForBudget for a pinned run.
var ErrPinned = errors.New("inventory is pinned")

// EvictForBudget closes an inventory index the load gate evicts for disk
// or retention. Distinct from Unload because it does NOT stamp
// UserUnloadedAt — the auto-loader is free to reload this run later if
// a newer (or the same) run is discovered and there's budget. Pinned
// runs are never auto-evicted: it refuses (ErrPinned) a pinned run,
// checked in the same critical section as the unload, so a pin that
// lands after the gate planned is never lost.
func (c *Catalog) EvictForBudget(ctx context.Context, id ID) error {
	return c.unloadInternal(ctx, id, unloadForBudget)
}

// Retract unloads a run whose fresh index the load gate found too big
// for the disk budget. Unlike EvictForBudget it unloads a pinned run;
// unlike Unload it doesn't mark the run deliberately removed. The pin
// and user-unload mark go back to what they were before the load, so a
// refused manual load leaves no pin behind.
func (c *Catalog) Retract(ctx context.Context, id ID) error {
	return c.unloadInternal(ctx, id, unloadRetract)
}

// unloadKind is who unloads a run, which decides what happens to its
// pin and user-unload mark.
type unloadKind int

const (
	// UnloadByUser stamps UserUnloadedAt and clears the pin.
	unloadByUser unloadKind = iota
	// UnloadForBudget refuses a pinned run and leaves the intent as is.
	unloadForBudget
	// UnloadRetract restores the intent from before the latest load.
	unloadRetract
)

func (c *Catalog) unloadInternal(ctx context.Context, id ID, kind unloadKind) error {
	c.mu.Lock()
	inv, exists := c.inventories[id]
	if !exists {
		c.mu.Unlock()

		return ErrNotFound
	}
	if inv.info.State != StateLoaded {
		c.mu.Unlock()

		return fmt.Errorf("%w: cannot unload from state %s", ErrInvalidState, inv.info.State)
	}
	if kind == unloadForBudget && inv.info.Pinned {
		c.mu.Unlock()

		return ErrPinned
	}
	inv.info.State = StateNotLoaded
	inv.info.NodeCount = 0
	inv.info.MaxDepth = 0
	inv.info.LoadedAt = time.Time{}
	inv.info.LoadDuration = 0
	inv.info.IndexBytes = 0
	switch kind {
	case unloadByUser:
		inv.info.UserUnloadedAt = time.Now()
		inv.info.Pinned = false
	case unloadRetract:
		inv.info.Pinned = inv.preLoad.pinned
		inv.info.UserUnloadedAt = inv.preLoad.userUnloadedAt
	case unloadForBudget:
	}
	// Take the index out under c.mu: a Load that starts once the state
	// reads NotLoaded installs its own index, which this unload must
	// neither close nor clear.
	old := inv.index
	inv.index = nil
	w := c.stageLocked(inv.info)
	free := c.beginFreeLocked(id)
	c.mu.Unlock()
	_ = c.persist(ctx, w)
	free(ctx, inv, old)

	return nil
}

// beginFreeLocked claims id's on-disk index for deletion. The returned
// func closes idx once its readers are done, deletes the files, and lets
// a waiting load build; the caller runs it without c.mu. A failed
// delete is logged: the memory side is already released. Caller holds
// c.mu.
func (c *Catalog) beginFreeLocked(id ID) func(context.Context, *managedInventory, *indexread.Index) {
	prev := c.freeing[id]
	done := make(chan struct{})
	c.freeing[id] = done

	return func(ctx context.Context, inv *managedInventory, idx *indexread.Index) {
		if prev != nil {
			<-prev
		}
		closeDrained(inv, idx)
		if c.removeIndex != nil {
			if err := c.removeIndex(id); err != nil {
				zerolog.Ctx(ctx).Warn().Err(err).Stringer("id", id).Msg("delete an unloaded run's index")
			}
		}
		c.mu.Lock()
		if c.freeing[id] == done {
			delete(c.freeing, id)
		}
		c.mu.Unlock()
		close(done)
	}
}

// closeDrained closes idx once every WithIndex reader that borrowed it
// has returned: readers hold inv.mu's read lock for the whole borrow.
// Runs without c.mu so other inventories stay available meanwhile.
func closeDrained(inv *managedInventory, idx *indexread.Index) {
	if idx == nil {
		return
	}
	inv.mu.Lock()
	defer inv.mu.Unlock()
	idx.Close()
}

// update applies fn to an inventory's info under c.mu and persists the
// result after releasing it.
func (c *Catalog) update(ctx context.Context, id ID, fn func(*Info)) error {
	c.mu.Lock()
	inv, exists := c.inventories[id]
	if !exists {
		c.mu.Unlock()

		return ErrNotFound
	}
	fn(&inv.info)
	w := c.stageLocked(inv.info)
	c.mu.Unlock()

	return c.persist(ctx, w)
}

// RecordAutoLoadFailure marks an auto-load attempt as failed, stamping
// both when it happened (failedAt) and when the next attempt is eligible
// (retryAt). FailedAt is what notification ordering sorts by; retryAt
// gates the next auto-load attempt. Pass time.Time{} for failedAt if the
// caller doesn't have a meaningful timestamp (legacy callers).
func (c *Catalog) RecordAutoLoadFailure(ctx context.Context, id ID, errStr string, failedAt, retryAt time.Time) error {
	return c.update(ctx, id, func(info *Info) {
		info.AutoLoadFailureCount++
		info.AutoLoadBackoffUntil = retryAt
		info.LastAutoLoadFailedAt = failedAt
		info.Error = errStr
	})
}

// touchedInfo returns inv.info with LastAccessedAt overlaid from the
// atomic. Callers must hold either c.mu or inv.mu while reading the
// rest of inv.info; this helper just patches in the atomic-tracked
// access timestamp.
func (c *Catalog) touchedInfo(inv *managedInventory) Info {
	out := inv.info
	if nano := inv.lastAccessedNano.Load(); nano > 0 {
		out.LastAccessedAt = time.Unix(0, nano)
	}

	return out
}

// TouchAccessed updates the in-memory LastAccessedAt used as the LRU
// tiebreak in eviction. Not persisted — restart resets every entry's
// access time, which is fine.
func (c *Catalog) TouchAccessed(id ID) {
	c.mu.RLock()
	inv, ok := c.inventories[id]
	c.mu.RUnlock()
	if ok {
		inv.touch()
	}
}

// touch records a use of inv's index. It's an atomic store, so readers
// that already hold inv (WithIndex) record it without the catalog lock.
func (inv *managedInventory) touch() {
	inv.lastAccessedNano.Store(time.Now().UnixNano())
}

// Get returns info about an inventory.
func (c *Catalog) Get(id ID) (Info, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	inv, exists := c.inventories[id]
	if !exists {
		return Info{}, false
	}

	return c.touchedInfo(inv), true
}

// LoadedBytes is the on-disk size of every loaded index: the disk-budget
// tracker's "used" figure, derived from catalog state on each call so it
// cannot drift as runs load, unload or get evicted. The runs in
// except are left out.
func (c *Catalog) LoadedBytes(except map[ID]bool) uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var total uint64
	for id, inv := range c.inventories {
		if inv.info.State == StateLoaded && !except[id] {
			total += inv.info.IndexBytes
		}
	}

	return total
}

// SetIndexBytes records an index's measured on-disk size.
func (c *Catalog) SetIndexBytes(ctx context.Context, id ID, bytes uint64) error {
	return c.update(ctx, id, func(info *Info) { info.IndexBytes = bytes })
}

// List returns info about all inventories.
func (c *Catalog) List() []Info {
	c.mu.RLock()
	defer c.mu.RUnlock()

	result := make([]Info, 0, len(c.inventories))
	for _, inv := range c.inventories {
		result = append(result, c.touchedInfo(inv))
	}

	return result
}

// Hydrate adds an inventory back to the manager with state and metadata
// previously persisted to a Store. If info.State is StateLoaded, the
// on-disk index at indexDir is opened; an Open failure flips the
// in-memory state to StateError but the inventory is still registered
// so the UI can show it (and the user can retry). For non-loaded
// states, indexDir is ignored.
func (c *Catalog) Hydrate(ctx context.Context, info Info, indexDir string) error {
	c.mu.Lock()
	if _, exists := c.inventories[info.ID]; exists {
		c.mu.Unlock()

		return ErrAlreadyExists
	}
	mi := &managedInventory{info: info}
	if info.State == StateLoaded {
		if indexDir == "" {
			mi.info.State = StateError
			mi.info.Error = "cannot rehydrate loaded inventory without index dir"
			mi.info.NodeCount = 0
			mi.info.MaxDepth = 0
			mi.info.HasTierData = false
		} else {
			// Opened without prefaulting: a restart serves at once and
			// PrefaultRestored warms the index afterwards, under the
			// same budget this plan reserves.
			m := c.planPrefaultLocked(mi, indexDir)
			idx, err := c.openServed(indexDir, nil)
			switch {
			case err != nil:
				mi.info.State = StateError
				mi.info.Error = err.Error()
				mi.info.NodeCount = 0
				mi.info.MaxDepth = 0
				mi.info.HasTierData = false
			default:
				mi.index = idx
				mi.info.NodeCount = idx.Count()
				mi.info.MaxDepth = idx.MaxDepth()
				mi.info.HasTierData = idx.HasTierData()
				mi.info.Totals = totalsOf(idx)
				if m != nil {
					c.restored = append(c.restored, restoredIndex{inv: mi, index: idx, dir: indexDir, manifest: m})
				}
			}
		}
	}
	c.inventories[info.ID] = mi
	w := c.stageLocked(mi.info)
	c.mu.Unlock()
	_ = c.persist(ctx, w)

	return nil
}

// WithIndex borrows the loaded index for the duration of fn. The index
// is guaranteed to remain open until fn returns; callers must not retain
// the pointer or any slice/string derived from mmap-backed memory beyond
// the call. Concurrent Unload/Remove/Close on the same inventory block
// until fn returns.
//
// Fn must not call back into the Catalog on a path that takes the
// write lock (Load, Unload, Remove, Hydrate) — those would deadlock
// against the read lock this call holds. Fn must also not recursively
// invoke WithIndex on the *same* inventory: Go's sync.RWMutex prohibits
// recursive RLock, and per-inventory locking would deadlock against any
// pending writer. Read-only calls (Get, List, WithIndex on a *different*
// inventory) are safe.
func (c *Catalog) WithIndex(id ID, fn func(*indexread.Index) error) error {
	return c.withIndex(id, fn, true)
}

// Peek is WithIndex without counting as a use: the last-access time
// that orders evictions stays as it was. For reads the user didn't ask
// for, like the overview's totals across every loaded run.
func (c *Catalog) Peek(id ID, fn func(*indexread.Index) error) error {
	return c.withIndex(id, fn, false)
}

func (c *Catalog) withIndex(id ID, fn func(*indexread.Index) error, touch bool) error {
	c.mu.RLock()
	inv, exists := c.inventories[id]
	if !exists {
		c.mu.RUnlock()

		return ErrNotFound
	}
	if inv.info.State != StateLoaded || inv.index == nil {
		c.mu.RUnlock()

		return ErrNotLoaded
	}
	idx := inv.index
	// Acquire the per-inventory read lock before releasing c.mu so a
	// concurrent Unload/Remove cannot slip in and close idx out from
	// under us. Lock ordering: c.mu → inv.mu (never the reverse).
	inv.mu.RLock()
	c.mu.RUnlock()
	defer inv.mu.RUnlock()
	if touch {
		defer inv.touch()
	}

	return fn(idx)
}

// WithTwoIndexes borrows two loaded indexes for the duration of fn —
// the read-side primitive for the Compare feature. Per-inventory
// locks are acquired in deterministic ID order so two callers comparing
// the same pair in opposite directions cannot deadlock. When idA == idB
// only one lock is taken and the same index pointer is passed in both
// positions, letting callers treat self-compare as a degenerate case.
// Returns ctx.Err() early without touching the catalog if ctx is
// already cancelled.
func (c *Catalog) WithTwoIndexes(ctx context.Context, idA, idB ID, fn func(a, b *indexread.Index) error) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("with two indexes: %w", err)
	}
	c.mu.RLock()
	invA, okA := c.inventories[idA]
	invB, okB := c.inventories[idB]
	if !okA || !okB {
		c.mu.RUnlock()

		return ErrNotFound
	}
	if invA.info.State != StateLoaded || invA.index == nil ||
		invB.info.State != StateLoaded || invB.index == nil {
		c.mu.RUnlock()

		return ErrNotLoaded
	}
	idxA, idxB := invA.index, invB.index

	if idA == idB {
		invA.mu.RLock()
		c.mu.RUnlock()
		defer invA.mu.RUnlock()
		defer invA.touch()

		return fn(idxA, idxA)
	}

	first, second := invA, invB
	if idA > idB {
		first, second = invB, invA
	}
	first.mu.RLock()
	second.mu.RLock()
	c.mu.RUnlock()
	defer second.mu.RUnlock()
	defer first.mu.RUnlock()
	defer func() {
		invA.touch()
		invB.touch()
	}()

	return fn(idxA, idxB)
}

// Remove removes an inventory from the manager. It blocks until any
// in-flight WithIndex reader on this inventory has returned. A run
// that is loading can't be removed: its build would publish an index
// nothing owns.
func (c *Catalog) Remove(ctx context.Context, id ID) error {
	c.mu.Lock()
	inv, exists := c.inventories[id]
	if !exists {
		c.mu.Unlock()

		return ErrNotFound
	}
	if inv.info.State == StateLoading {
		c.mu.Unlock()

		return fmt.Errorf("%w: cannot remove from state %s", ErrInvalidState, StateLoading)
	}
	delete(c.inventories, id)
	old := inv.index
	inv.index = nil
	w := c.stageDeleteLocked(id)
	free := c.beginFreeLocked(id)
	c.mu.Unlock()
	_ = c.persist(ctx, w)
	free(ctx, inv, old)

	return nil
}

// Close closes all loaded inventories and clears the manager. It blocks
// until any in-flight WithIndex readers have returned.
func (c *Catalog) Close() error {
	c.stopSaving()
	c.mu.Lock()
	invs := c.inventories
	c.inventories = make(map[ID]*managedInventory)
	c.mu.Unlock()

	var firstErr error
	for _, inv := range invs {
		inv.mu.Lock()
		if inv.index != nil {
			if err := inv.index.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		inv.mu.Unlock()
	}

	return firstErr
}
