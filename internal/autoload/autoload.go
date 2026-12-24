// Package autoload polls S3 for new inventory runs and queues loads
// for configurations whose auto_load flag is set.
package autoload

import (
	"context"
	"errors"
	"fmt"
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

// Backoff bounds for failed polls and failed loads. Fixed: the only
// callers that varied them were unit tests, and the curve (1m base,
// 1h ceiling, doubling) suits the polling cadence regardless of deploy.
const (
	minBackoff = time.Minute
	maxBackoff = time.Hour
)

// Config holds the AutoLoader's runtime knobs. Zero values pick
// sensible defaults (15m poll, 1m–1h backoff). Concurrency is owned by
// the jobs scheduler, not the AutoLoader.
type Config struct {
	PollInterval     time.Duration
	DefaultRetention uint32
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
// per-stage timeline for the drawer.
type LoaderFunc func(ctx context.Context, disc inventory.Inventory, onProgress events.ProgressFunc, eventBus *events.Bus) error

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
	discovery   Discovery
	loader      LoaderFunc
	submitter   Submitter
	history     JobHistory
	configStore *inventory.ConfigStore
	manager     *inventory.Catalog
	logger      *zerolog.Logger
	now         func() time.Time
	stop        chan struct{}
	kick        chan struct{} // a pending PollNow; one is enough
	cfg         Config
	wg          sync.WaitGroup
	mu          sync.Mutex
	stopped     bool
}

// Deps groups the required collaborators for an AutoLoader. All
// fields must be non-nil; nil values produce nil-deref panics on first
// use rather than at construction.
type Deps struct {
	Discovery   Discovery
	Loader      LoaderFunc
	Submitter   Submitter
	History     JobHistory
	ConfigStore *inventory.ConfigStore
	Manager     *inventory.Catalog
}

// New constructs an AutoLoader; logger may be nil.
func New(cfg Config, deps Deps, logger *zerolog.Logger) *AutoLoader {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.DefaultRetention == 0 {
		cfg.DefaultRetention = inventory.DefaultRetentionCount
	}
	if logger == nil {
		nop := zerolog.Nop()
		logger = &nop
	}

	return &AutoLoader{
		cfg:         cfg,
		discovery:   deps.Discovery,
		loader:      deps.Loader,
		submitter:   deps.Submitter,
		history:     deps.History,
		configStore: deps.ConfigStore,
		manager:     deps.Manager,
		logger:      logger,
		now:         time.Now,
		stop:        make(chan struct{}),
		kick:        make(chan struct{}, 1),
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
	configs, err := a.configStore.List(ctx)
	if err != nil {
		a.logger.Error().Err(err).Msg("autoload: list configs")

		return
	}
	enabled := map[string]inventory.Config{}
	for _, c := range configs {
		if c.AutoLoad && (c.PollBackoffUntil.IsZero() || a.now().After(c.PollBackoffUntil)) {
			enabled[c.ConfigID()] = c
		}
	}
	if len(enabled) == 0 {
		return
	}
	merged, err := a.discovery.List(ctx)
	if err != nil {
		a.logger.Error().Err(err).Msg("autoload: discover")
		a.recordPollFailure(ctx, enabled, err.Error())

		return
	}
	byConfig := map[string][]inventory.MergedInventory{}
	for i := range merged {
		key := merged[i].ConfigID()
		byConfig[key] = append(byConfig[key], merged[i])
	}
	queue := a.pickTargets(ctx, byConfig, enabled)
	for k := range enabled {
		c := enabled[k]
		if err := a.configStore.RecordPoll(ctx, c.Source, c.Name, inventory.PollState{LastPolledAt: a.now()}); err != nil {
			a.logger.Warn().Err(err).Str("config_id", c.ConfigID()).Msg("autoload: persist poll-success state")
		}
	}
	a.runQueue(ctx, queue)
}

// pickTargets returns, per enabled configuration, the newest run that
// should be loaded next. Only the newest `retention` runs are
// candidates: once they are loaded (or deliberately unloaded, or their
// build cancelled, or backing off) nothing older is loaded, otherwise loading an older run would
// evict a newer one and the next tick would reload it, forever.
func (a *AutoLoader) pickTargets(ctx context.Context, byConfig map[string][]inventory.MergedInventory, enabled map[string]inventory.Config) []inventory.Inventory {
	var queue []inventory.Inventory
	for cfgID, cfg := range enabled {
		runs := slices.DeleteFunc(slices.Clone(byConfig[cfgID]), func(r inventory.MergedInventory) bool {
			return r.Run == "" || r.ManifestKey == ""
		})
		slices.SortStableFunc(runs, func(a, b inventory.MergedInventory) int { return strings.Compare(b.Run, a.Run) })
		retention := cfg.RetentionCount
		if retention == 0 {
			retention = a.cfg.DefaultRetention
		}
		if uint32(len(runs)) > retention {
			runs = runs[:retention]
		}
		var target inventory.Inventory
		for i := range runs {
			r := &runs[i]
			info, ok := a.manager.Get(r.CompositeID())
			if ok {
				if info.State == inventory.StateLoaded || info.State == inventory.StateLoading {
					continue
				}
				if !info.UserUnloadedAt.IsZero() {
					continue
				}
				if !info.AutoLoadBackoffUntil.IsZero() && a.now().Before(info.AutoLoadBackoffUntil) {
					continue
				}
			}
			if a.cancelled(ctx, r.CompositeID()) {
				continue
			}
			target = r.Inventory

			break
		}
		if target.Run != "" {
			queue = append(queue, target)
		}
	}

	return queue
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
func (a *AutoLoader) runQueue(ctx context.Context, queue []inventory.Inventory) {
	for i := range queue {
		select {
		case <-ctx.Done():
			return
		case <-a.stop:
			return
		default:
		}
		a.loadOne(ctx, queue[i])
	}
}

func (a *AutoLoader) loadOne(ctx context.Context, target inventory.Inventory) {
	id := target.CompositeID()
	work := func(jobCtx context.Context, report func(jobs.Update)) error {
		// Recorder translates extsort pipeline events into Update.Stages so
		// the drawer's per-stage timeline is populated for auto-loaded runs
		// the same way it is for manual loads.
		recorder := jobs.NewRecorder(report)
		defer recorder.Close()
		err := a.loader(jobCtx, target, recorder.OnProgress, recorder.Bus())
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

		return
	}
	_, err := a.submitter.Submit(ctx, id, jobs.KindBuild, work)
	switch {
	case err == nil, errors.Is(err, jobs.ErrDuplicateInventory):
		// Submitted, or already building — nothing more to do.
	case errors.Is(err, jobs.ErrShutdown):
		a.logger.Debug().Str("id", string(id)).Msg("autoload: scheduler shut down, skipping submit")
	default:
		// Recorded on the run, so the row and the issues banner show it.
		a.recordLoadFailure(ctx, id, fmt.Errorf("queue auto-load: %w", err))
	}
}

// recordLoadFailure applies the budget-refusal or exponential-backoff
// bookkeeping for a failed auto-load. Runs inside the job's work
// closure, where the load outcome is observed.
func (a *AutoLoader) recordLoadFailure(ctx context.Context, id inventory.ID, err error) {
	if refused, ok := errors.AsType[*loadcontrol.BudgetRefusedError](err); ok {
		// Budget refusal: surface via Manager so the UI can show the
		// reason next to the row. Don't apply backoff — we want to
		// retry next tick if budget frees up.
		_ = a.manager.RecordAutoLoadFailure(ctx, id, refused.Error(), a.now(), time.Time{})
		a.logger.Warn().Str("id", string(id)).Err(err).Msg("autoload: budget refused")

		return
	}
	info, _ := a.manager.Get(id)
	now := a.now()
	delay := backoffDelay(minBackoff, maxBackoff, info.AutoLoadFailureCount)
	retryAt := now.Add(delay)
	_ = a.manager.RecordAutoLoadFailure(ctx, id, err.Error(), now, retryAt)
	a.logger.Error().Str("id", string(id)).Time("retry_at", retryAt).Err(err).Msg("autoload: failed; backing off")
}

func (a *AutoLoader) recordPollFailure(ctx context.Context, enabled map[string]inventory.Config, msg string) {
	for _, c := range enabled {
		failures := c.PollFailureCount + 1
		state := inventory.PollState{
			LastPolledAt: c.LastPolledAt,
			BackoffUntil: a.now().Add(backoffDelay(minBackoff, maxBackoff, failures)),
			LastError:    msg,
			FailureCount: failures,
		}
		if err := a.configStore.RecordPoll(ctx, c.Source, c.Name, state); err != nil {
			a.logger.Warn().Err(err).Str("config_id", c.ConfigID()).Msg("autoload: persist poll-failure state")
		}
	}
}

// backoffDelay returns minBackoff * 2^count, clamped to maxBackoff and
// capped against shift overflow when count grows beyond int64 width.
func backoffDelay(minBackoff, maxBackoff time.Duration, count uint32) time.Duration {
	if count >= 32 {
		return maxBackoff
	}
	delay := minBackoff << count
	if delay <= 0 || delay > maxBackoff {
		return maxBackoff
	}

	return delay
}
