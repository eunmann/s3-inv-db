// Package autoload polls S3 for new inventory runs and queues loads
// for the configurations its policies turn on.
package autoload

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/internal/loadcontrol"
	"github.com/eunmann/s3-inv-db/pkg/extsort/events"
	"github.com/rs/zerolog"
)

// DefaultPollInterval is the fallback polling interval for an
// AutoLoader created with a zero PollInterval. Exported so the
// server binary's CLI flag default stays in sync.
const DefaultPollInterval = 15 * time.Minute

// Backoff bounds for failed loads: doubling from the first to the second,
// or to the third for one the disk budget refuses, which costs no build.
const (
	minBackoff        = time.Minute
	maxBackoff        = 24 * time.Hour
	maxRefusedBackoff = time.Hour
)

// Config holds the AutoLoader's settings; a zero PollInterval means
// DefaultPollInterval. Concurrency is owned by the jobs scheduler.
type Config struct {
	Policies     inventory.Policies
	PollInterval time.Duration
}

type Discovery interface {
	Enabled() bool
	List(ctx context.Context) ([]inventory.MergedInventory, error)
	// PrepareDiscovered registers a run in the catalog, so a job can
	// be recorded for it.
	PrepareDiscovered(ctx context.Context, disc inventory.Inventory) error
}

// LoaderFunc loads a single discovered inventory, reporting progress.
// Callers wire Discovery.AutoLoadWith here. The eventBus, if non-nil,
// is plumbed to the build pipeline so jobs.Recorder can collect a
// per-stage timeline for the build log. The loader calls admitted once
// the load has its disk reserved.
type LoaderFunc func(ctx context.Context, disc inventory.Inventory, onProgress events.ProgressFunc, eventBus *events.Bus, admitted func()) error

// Submitter routes a load through the jobs scheduler so auto-loads get
// the same tracking, dedup, and concurrency limiting as manual builds.
type Submitter interface {
	Submit(ctx context.Context, invID inventory.ID, kind jobs.Kind, work jobs.Work, opts ...jobs.SubmitOption) (jobs.Job, error)
}

// JobHistory tells whether a run's latest build was cancelled.
type JobHistory interface {
	LatestForInventory(ctx context.Context, invID inventory.ID) (jobs.Job, error)
}

// AutoLoader polls Discovery on a ticker and submits new runs as jobs.
type AutoLoader struct {
	discovery Discovery
	loader    LoaderFunc
	submitter Submitter
	history   JobHistory
	manager   *inventory.Catalog
	logger    *zerolog.Logger
	now       func() time.Time
	stop      chan struct{}
	kick      chan struct{} // a pending PollNow; one is enough
	cfg       Config
	wg        sync.WaitGroup
	mu        sync.Mutex
	stopped   bool
}

// Deps groups the required collaborators for an AutoLoader. All
// fields must be non-nil; nil values produce nil-deref panics on first
// use rather than at construction.
type Deps struct {
	Discovery Discovery
	Loader    LoaderFunc
	Submitter Submitter
	History   JobHistory
	Manager   *inventory.Catalog
}

// New constructs an AutoLoader; logger may be nil.
func New(cfg Config, deps Deps, logger *zerolog.Logger) *AutoLoader {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if logger == nil {
		nop := zerolog.Nop()
		logger = &nop
	}

	return &AutoLoader{
		cfg:       cfg,
		discovery: deps.Discovery,
		loader:    deps.Loader,
		submitter: deps.Submitter,
		history:   deps.History,
		manager:   deps.Manager,
		logger:    logger,
		now:       time.Now,
		stop:      make(chan struct{}),
		kick:      make(chan struct{}, 1),
	}
}

// PollNow makes the poll loop run a tick now instead of at the next
// interval. It doesn't wait; calls while a tick is already pending are
// folded into it.
func (a *AutoLoader) PollNow() {
	select {
	case a.kick <- struct{}{}:
	default:
	}
}

// Start launches the poll loop.
func (a *AutoLoader) Start(ctx context.Context) {
	a.wg.Add(1)
	go a.run(ctx)
}

// Stop signals the poll loop to exit and waits.
func (a *AutoLoader) Stop() {
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()

		return
	}
	a.stopped = true
	close(a.stop)
	a.mu.Unlock()
	a.wg.Wait()
}

func (a *AutoLoader) run(ctx context.Context) {
	defer a.wg.Done()
	a.tick(ctx)
	t := time.NewTicker(a.cfg.PollInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.stop:
			return
		case <-t.C:
			a.tick(ctx)
		case <-a.kick:
			a.tick(ctx)
		}
	}
}

func (a *AutoLoader) tick(ctx context.Context) {
	if !a.discovery.Enabled() {
		return
	}
	merged, err := a.discovery.List(ctx)
	if err != nil {
		a.logger.Error().Err(err).Msg("autoload: discover")

		return
	}
	byConfig := map[string][]inventory.MergedInventory{}
	for i := range merged {
		key := merged[i].ConfigID()
		if merged[i].Run != "" && merged[i].ManifestKey != "" && a.cfg.Policies.For(key).AutoLoad {
			byConfig[key] = append(byConfig[key], merged[i])
		}
	}
	a.runQueue(ctx, a.pickTargets(ctx, byConfig))
}

// pickTargets returns the runs to load, in order: every configuration's
// newest run before any second run, and newer runs first among equals.
// Only the newest runs a policy keeps are candidates. One that was
// unloaded by hand, cancelled or is backing off is not replaced by a run
// past retention, which would be evicted and loaded again forever.
func (a *AutoLoader) pickTargets(ctx context.Context, byConfig map[string][]inventory.MergedInventory) []inventory.Inventory {
	type target struct {
		inv  inventory.Inventory
		rank int // 0 for its configuration's newest run
	}
	var targets []target
	for _, cfgID := range slices.Sorted(maps.Keys(byConfig)) {
		runs := byConfig[cfgID]
		slices.SortStableFunc(runs, func(a, b inventory.MergedInventory) int { return strings.Compare(b.Run, a.Run) })
		runs = runs[:min(len(runs), int(a.cfg.Policies.For(cfgID).Keep))]
		for rank := range runs {
			if a.loadable(ctx, runs[rank].CompositeID()) {
				targets = append(targets, target{inv: runs[rank].Inventory, rank: rank})
			}
		}
	}
	slices.SortStableFunc(targets, func(a, b target) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), strings.Compare(b.inv.Run, a.inv.Run))
	})
	queue := make([]inventory.Inventory, len(targets))
	for i := range targets {
		queue[i] = targets[i].inv
	}

	return queue
}

// loadable reports whether id isn't loaded and nothing holds it back.
func (a *AutoLoader) loadable(ctx context.Context, id inventory.ID) bool {
	if info, ok := a.manager.Get(id); ok {
		if info.State == inventory.StateLoaded || info.State == inventory.StateLoading ||
			!info.UserUnloadedAt.IsZero() || a.now().Before(info.AutoLoadBackoffUntil) {
			return false
		}
	}

	return !a.cancelled(ctx, id)
}

// cancelled reports whether the user stopped the run's latest build: it
// is then theirs to start again. A failed lookup counts as cancelled, so
// a build the user stopped never restarts on its own.
func (a *AutoLoader) cancelled(ctx context.Context, id inventory.ID) bool {
	j, err := a.history.LatestForInventory(ctx, id)
	if errors.Is(err, jobs.ErrStoreNotFound) {
		return false
	}
	if err != nil {
		a.logger.Warn().Err(err).Stringer("id", id).Msg("autoload: look up latest build")

		return true
	}

	return j.State == jobs.StateCancelled
}

// runQueue submits each target as a build job. Submit returns
// immediately; the scheduler owns concurrency limiting and dedup, so a
// run already building (manually or from a prior tick) is rejected with
// ErrDuplicateInventory and skipped.
//
// Builds may overlap, but the disk budget admits them in queue order:
// each waits until those ahead of it are admitted or over, so an older
// run never takes the room of a newer one. The scheduler starts jobs in
// submission order, so those ahead never wait for this one's slot.
func (a *AutoLoader) runQueue(ctx context.Context, queue []inventory.Inventory) {
	settled := make([]chan struct{}, len(queue))
	for i := range queue {
		settled[i] = make(chan struct{})
	}
	for i := range queue {
		select {
		case <-ctx.Done():
			return
		case <-a.stop:
			return
		default:
		}
		a.loadOne(ctx, queue[i], settled[:i], sync.OnceFunc(func() { close(settled[i]) }))
	}
}

// awaitAll waits until every channel is closed.
func awaitAll(ctx context.Context, ahead []chan struct{}) error {
	for _, ch := range ahead {
		select {
		case <-ch:
		case <-ctx.Done():
			return fmt.Errorf("wait for the loads ahead: %w", ctx.Err())
		}
	}

	return nil
}

// loadOne submits target, to be admitted after the loads ahead. It calls
// settle once target is admitted or won't be.
func (a *AutoLoader) loadOne(ctx context.Context, target inventory.Inventory, ahead []chan struct{}, settle func()) {
	id := target.CompositeID()
	work := func(jobCtx context.Context, report func(jobs.Update)) error {
		defer settle()
		if err := awaitAll(jobCtx, ahead); err != nil {
			return err
		}
		// Recorder translates extsort pipeline events into Update.Stages so
		// auto-loaded runs have a build log like those loaded by hand.
		recorder := jobs.NewRecorder(report)
		defer recorder.Close()
		err := a.loader(jobCtx, target, recorder.OnProgress, recorder.Bus(), settle)
		if err != nil {
			// A cancelled load (server shutdown) is not a load failure and
			// must not consume the backoff budget.
			if jobCtx.Err() == nil {
				a.recordLoadFailure(jobCtx, id, err)
			}

			return err
		}
		a.logger.Info().Str("id", string(id)).Msg("autoload: loaded")

		return nil
	}

	// The job row references the run's catalog row, so the run must be
	// registered before the job is queued: a run discovered but never
	// loaded by hand has no row yet, and its every auto-load failed to
	// queue (a foreign-key error only the server log saw).
	if err := a.discovery.PrepareDiscovered(ctx, target); err != nil {
		a.logger.Error().Str("id", string(id)).Err(err).Msg("autoload: register run")
		settle()

		return
	}
	_, err := a.submitter.Submit(ctx, id, jobs.KindBuild, work, jobs.WithOnEnd(settle))
	if err != nil {
		settle()
	}
	switch {
	case err == nil, errors.Is(err, jobs.ErrDuplicateInventory):
		// Submitted, or already building — nothing more to do.
	case errors.Is(err, jobs.ErrShutdown):
		a.logger.Debug().Str("id", string(id)).Msg("autoload: scheduler shut down, skipping submit")
	default:
		// Recorded on the run, so the row and the notifications show it.
		a.recordLoadFailure(ctx, id, fmt.Errorf("queue auto-load: %w", err))
	}
}

// recordLoadFailure records a failed or refused auto-load on the run,
// with an exponential backoff. Runs inside the job's work closure,
// where the load outcome is observed.
func (a *AutoLoader) recordLoadFailure(ctx context.Context, id inventory.ID, err error) {
	info, _ := a.manager.Get(id)
	now := a.now()
	level, limit := zerolog.ErrorLevel, maxBackoff
	if _, refused := errors.AsType[*loadcontrol.BudgetRefusedError](err); refused {
		level, limit = zerolog.WarnLevel, maxRefusedBackoff
	}
	retry := retryAt(&info, now, limit)
	_ = a.manager.RecordAutoLoadFailure(ctx, id, err.Error(), now, retry) // a failed write is logged and retried
	a.logger.WithLevel(level).Str("id", string(id)).Time("retry_at", retry).Err(err).Msg("autoload: not loaded; backing off")
}

// RetryAt is when a run described by info, whose load failed at now, may
// load by itself again: after twice its previous wait, as far as it went.
func RetryAt(info *inventory.Info, now time.Time) time.Time {
	return retryAt(info, now, maxBackoff)
}

func retryAt(info *inventory.Info, now time.Time, limit time.Duration) time.Time {
	waited := info.AutoLoadBackoffUntil.Sub(info.LastAutoLoadFailedAt)

	return now.Add(min(max(2*min(waited, limit), minBackoff), limit))
}
