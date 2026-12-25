package jobs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/rs/zerolog"
)

// Work is the user's code for one job. It runs on a background
// goroutine. The report function posts progress updates back to
// subscribers. Returning an error transitions the job to failed;
// returning nil with no ctx cancellation transitions to succeeded.
type Work func(ctx context.Context, report func(Update)) error

// ErrNotFound is returned by Cancel for unknown job IDs.
var ErrNotFound = errors.New("job not found")

// ErrShutdown is returned by Submit after Shutdown has been called.
var ErrShutdown = errors.New("job manager is shut down")

// shutdownAbortMsg is the error of a job Shutdown stopped.
const shutdownAbortMsg = "interrupted: the server shut down"

// ErrDuplicateInventory is returned by Submit when a live (queued or
// running) job already exists for the inventory. The returned Job
// carries the existing job's ID so callers can surface or join it.
var ErrDuplicateInventory = errors.New("inventory already has a live job")

// defaultMaxConcurrency bounds simultaneously-running jobs when no
// WithMaxConcurrency option is given. Builds are CPU- and disk-heavy and
// already parallelise internally, so serialising them is the safe default.
const defaultMaxConcurrency = 1

// jobStore is the persistence sink Scheduler writes job snapshots to.
// Defaulted to a no-op so tests can construct a Scheduler without a
// real database.
type jobStore interface {
	Upsert(ctx context.Context, j Job) error
}

type noopJobStore struct{}

func (noopJobStore) Upsert(context.Context, Job) error { return nil }

// Scheduler owns the in-memory registry of live jobs and their cancel
// handles. Job snapshots are broadcast on Bus as they change, so the
// SSE handler can push updates to the UI, and persisted to the attached
// store: every state transition synchronously, running progress at most
// once per progressPersistEvery. When no store is wired (via SetStore or NewScheduler's store
// arg) persistence is silently dropped.
type Scheduler struct {
	logger          zerolog.Logger
	store           jobStore
	bus             *Bus
	cancels         map[ID]context.CancelCauseFunc
	liveByInventory map[inventory.ID]ID
	// live holds the newest snapshot of every job until its run
	// returns, so readers see progress as it is published instead of
	// the store's copy, which trails it by up to progressPersistEvery.
	live map[ID]Job
	// waiting holds the start signals of queued jobs in submission
	// order; running counts the slots taken.
	waiting        []chan struct{}
	running        int
	maxConcurrency int
	// progressPersistEvery spaces out progress writes to the store; see
	// progressPersister.
	progressPersistEvery time.Duration
	// finalRetryDelay is the pause before the first retry of a job's
	// final write; each later one doubles.
	finalRetryDelay time.Duration
	wg              sync.WaitGroup
	mu              sync.Mutex
	shutdown        bool
}

// Option configures a Scheduler at construction. See WithLogger.
type Option func(*Scheduler)

// WithLogger installs the Scheduler's background logger; without it,
// background goroutine errors that can't surface to a caller are
// suppressed (zerolog.Nop()).
func WithLogger(l zerolog.Logger) Option {
	return func(s *Scheduler) { s.logger = l }
}

// WithMaxConcurrency caps how many jobs run work simultaneously. Excess
// jobs stay queued until a slot frees. N <= 0 falls back to the default.
func WithMaxConcurrency(n int) Option {
	return func(s *Scheduler) {
		if n > 0 {
			s.maxConcurrency = n
		}
	}
}

// NewScheduler wires a Store and a Bus. A nil store is replaced with a
// no-op so tests don't need a SQLite handle.
func NewScheduler(store *Store, bus *Bus, opts ...Option) *Scheduler {
	s := &Scheduler{
		bus:             bus,
		cancels:         make(map[ID]context.CancelCauseFunc),
		liveByInventory: make(map[inventory.ID]ID),
		live:            make(map[ID]Job),
		logger:          zerolog.Nop(),
		store:           noopJobStore{},
		maxConcurrency:  defaultMaxConcurrency,

		progressPersistEvery: defaultProgressPersistEvery,
		finalRetryDelay:      defaultFinalRetryDelay,
	}
	if store != nil {
		s.store = store
	}
	for _, opt := range opts {
		opt(s)
	}

	return s
}

// submission is a job being submitted and what to do around its run.
type submission struct {
	onEnd func()
	job   Job
}

// SubmitOption seeds non-derived fields on a newly-created job before
// it's persisted and run.
type SubmitOption func(*submission)

// WithOnEnd calls f once the job has ended, even if it was cancelled
// while queued and its work never ran. A refused Submit doesn't call it.
func WithOnEnd(f func()) SubmitOption {
	return func(s *submission) { s.onEnd = f }
}

// WithFollowOn links a new job to the terminal prev it retries: it
// carries prev's ID as PrevJobID and increments AttemptCount so the
// build log's earlier attempts populate.
func WithFollowOn(prev Job) SubmitOption {
	return func(s *submission) {
		s.job.PrevJobID = prev.ID
		s.job.AttemptCount = max(prev.AttemptCount, 1) + 1
	}
}

// Submit creates a job in the queued state, kicks off work on a fresh
// goroutine, and returns the initial snapshot. The cancel handle is
// registered before the bus publish so a Cancel triggered by an
// immediate SSE consumer can't race in before the goroutine starts.
//
// The parent ctx is used only to plumb logger/values into the job (via
// context.WithoutCancel) — the job's lifetime is decoupled from the
// caller's so the work outlives its submitter (e.g. an HTTP request).
func (s *Scheduler) Submit(parent context.Context, invID inventory.ID, kind Kind, work Work, opts ...SubmitOption) (Job, error) {
	id, err := newJobID()
	if err != nil {
		return Job{}, fmt.Errorf("mint job id: %w", err)
	}
	// Hold the lock long enough to (a) reject post-shutdown submits and
	// (b) register the cancel handle + bump the wait group atomically
	// with the goroutine launch. That way Shutdown's wg.Wait can't miss
	// a goroutine that was about to start.
	ctx, cancel := context.WithCancelCause(context.WithoutCancel(parent))
	s.mu.Lock()
	if s.shutdown {
		s.mu.Unlock()
		cancel(nil)

		return Job{}, ErrShutdown
	}
	// Dedup by inventory: one live job per inventory. The in-memory map is
	// authoritative — prior-process live jobs are marked aborted at boot,
	// so it always reflects exactly the jobs this process is running.
	// A job whose final state is still being written has ended.
	if existing, ok := s.liveByInventory[invID]; ok && !s.live[existing].State.IsTerminal() {
		s.mu.Unlock()
		cancel(nil)

		return Job{ID: existing, InventoryID: invID}, ErrDuplicateInventory
	}

	sub := submission{job: Job{
		ID:          id,
		InventoryID: invID,
		Kind:        kind,
		State:       StateQueued,
	}}
	for _, opt := range opts {
		opt(&sub)
	}
	job := sub.job
	if err := s.store.Upsert(ctx, job); err != nil {
		s.mu.Unlock()
		cancel(nil)

		return Job{}, fmt.Errorf("queue job %s: %w", job.ID, err)
	}
	s.cancels[job.ID] = cancel
	s.liveByInventory[invID] = job.ID
	s.live[job.ID] = job
	start := s.enqueueLocked()
	s.wg.Add(1)
	s.mu.Unlock()

	s.bus.Publish(job)
	go func() {
		defer s.wg.Done()
		s.run(ctx, cancel, job, work, start)
		if sub.onEnd != nil {
			sub.onEnd()
		}
	}()

	return job, nil
}

// enqueueLocked returns a channel closed once the job may start: now if
// a slot is free, else after every job queued before it. Caller holds
// s.mu.
func (s *Scheduler) enqueueLocked() chan struct{} {
	start := make(chan struct{})
	if s.running < s.maxConcurrency {
		s.running++
		close(start)
	} else {
		s.waiting = append(s.waiting, start)
	}

	return start
}

// releaseSlot passes a finished job's slot to the next in line.
func (s *Scheduler) releaseSlot() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.waiting) == 0 {
		s.running--

		return
	}
	close(s.waiting[0])
	s.waiting = slices.Delete(s.waiting, 0, 1)
}

// abandonStart gives up a queued job's place in line, or the slot it was
// handed meanwhile.
func (s *Scheduler) abandonStart(start chan struct{}) {
	s.mu.Lock()
	i := slices.Index(s.waiting, start)
	if i >= 0 {
		s.waiting = slices.Delete(s.waiting, i, i+1)
	}
	s.mu.Unlock()
	if i < 0 {
		s.releaseSlot()
	}
}

// awaitStart waits for a queued job's turn and reports whether it holds
// a slot, for the caller to release. A job cancelled by then, even just
// as its turn came, holds none.
func (s *Scheduler) awaitStart(ctx context.Context, start chan struct{}) bool {
	select {
	case <-start:
		if ctx.Err() == nil {
			return true
		}
	case <-ctx.Done():
	}
	s.abandonStart(start)

	return false
}

// Cancel signals the cancel func associated with id. Returns ErrNotFound
// if the job isn't currently live (already finished, or never existed).
func (s *Scheduler) Cancel(id ID) error {
	s.mu.Lock()
	cancel, ok := s.cancels[id]
	s.mu.Unlock()
	if !ok {
		return ErrNotFound
	}
	cancel(nil)

	return nil
}

// Shutdown cancels every live job, refuses new Submit calls
// (returning ErrShutdown), and waits for in-flight goroutines to
// finish, up to ctx's deadline. Idempotent. Call from the server's
// graceful shutdown path so in-flight builds don't outlive the
// process.
func (s *Scheduler) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.shutdown = true
	for _, cancel := range s.cancels {
		cancel(ErrShutdown)
	}
	s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("shutdown: %w", ctx.Err())
	}
}

func (s *Scheduler) run(ctx context.Context, cancel context.CancelCauseFunc, job Job, work Work, start chan struct{}) {
	defer func() {
		s.mu.Lock()
		delete(s.cancels, job.ID)
		delete(s.live, job.ID)
		if s.liveByInventory[job.InventoryID] == job.ID {
			delete(s.liveByInventory, job.InventoryID)
		}
		s.mu.Unlock()
		cancel(nil)
	}()

	// Wait for a concurrency slot. A job cancelled or shut down while
	// still queued never starts work — it transitions straight to
	// cancelled so the UI doesn't show it stuck in queued.
	if !s.awaitStart(ctx, start) {
		job.State = StateCancelled
		if errors.Is(context.Cause(ctx), ErrShutdown) {
			job.State, job.Error = StateAborted, shutdownAbortMsg
		}
		job.FinishedAt = time.Now()
		s.finish(context.WithoutCancel(ctx), &job)

		return
	}
	defer s.releaseSlot()

	job.State = StateRunning
	job.StartedAt = time.Now()
	job.StepStartedAt = job.StartedAt
	s.persistAndPublish(ctx, &job)

	// Progress writes outlive a cancel the way the final write does: the
	// job is still running until work returns.
	progress := s.newProgressPersister(context.WithoutCancel(ctx))

	// report applies a non-zero diff to the job and broadcasts. A stage
	// or step transition resets quantitative progress so the UI doesn't
	// show stale done/total from the previous counter (e.g.
	// "downloading 10/10" while we've already moved on to "building"),
	// and restarts the clock the counter's ETA extrapolates from. An
	// update without a Stage (the recorder's event-driven timeline
	// updates) leaves the counter alone. reportMu serialises
	// mutation of `job` across the synchronous work callback and the
	// async Recorder drain goroutine which also calls report.
	var reportMu sync.Mutex
	report := func(u Update) {
		reportMu.Lock()
		defer reportMu.Unlock()
		if u.Stage != "" && (u.Stage != job.Stage || u.Step != job.Step) {
			job.Stage = u.Stage
			job.Step = u.Step
			job.StepStartedAt = time.Now()
			job.Progress = 0
			job.StageDone = 0
			job.StageTotal = 0
		}
		if u.Progress > 0 {
			job.Progress = u.Progress
		}
		if u.StageTotal > 0 {
			job.StageTotal = u.StageTotal
		}
		if u.StageDone > 0 {
			job.StageDone = u.StageDone
		}
		if u.Stages != nil {
			job.Stages = u.Stages
		}
		// Diagnostic counters are monotonic within a job; last-non-zero
		// wins so the scheduler can ignore zero-value Updates that
		// happen to omit them.
		if u.SpillCount > job.SpillCount {
			job.SpillCount = u.SpillCount
		}
		if u.SpillBytes > job.SpillBytes {
			job.SpillBytes = u.SpillBytes
		}
		if u.MergeRounds > job.MergeRounds {
			job.MergeRounds = u.MergeRounds
		}
		if u.MergeBytes > job.MergeBytes {
			job.MergeBytes = u.MergeBytes
		}
		s.track(job)
		s.bus.Publish(job)
		progress.offer(job)
	}

	err := work(ctx, report)
	// The terminal state below is written last: no progress write may
	// land after it.
	progress.stop()
	reportMu.Lock()
	job.FinishedAt = time.Now()
	switch {
	case errors.Is(context.Cause(ctx), ErrShutdown):
		// Not the user's choice: the server is stopping. Aborted, like
		// a job a hard stop leaves behind, so the UI says so.
		job.State, job.Error = StateAborted, shutdownAbortMsg
	case errors.Is(ctx.Err(), context.Canceled):
		job.State = StateCancelled
		if err != nil {
			job.Error = err.Error()
		}
	case err != nil:
		job.State = StateFailed
		job.Error = err.Error()
	default:
		job.State = StateSucceeded
		job.Progress = 100
	}
	closeOpenStages(&job, job.FinishedAt, job.State, job.Error)
	// Final persist must succeed even after ctx is cancelled — that's
	// how the UI learns the job actually transitioned to cancelled/failed.
	s.finish(context.WithoutCancel(ctx), &job)
	reportMu.Unlock()
}

// closeOpenStages stamps EndedAt/Duration on every in-progress stage
// when the job hits a terminal state. Failed/cancelled/aborted stages
// also get an Err so the build log's steps surface the cause
// instead of looking like an unfinished spinner. Clones the slice
// before mutating so already-published snapshots stay immutable across
// the SSE marshal.
func closeOpenStages(j *Job, when time.Time, st State, jobErr string) {
	if len(j.Stages) == 0 {
		return
	}
	cloned := make([]StageRecord, len(j.Stages))
	copy(cloned, j.Stages)
	j.Stages = cloned
	for i := range j.Stages {
		s := &j.Stages[i]
		if !s.InProgress() {
			continue
		}
		s.EndedAt = when
		s.Duration = when.Sub(s.StartedAt)
		if s.Err != "" {
			continue
		}
		switch st {
		case StateFailed:
			if jobErr != "" {
				s.Err = jobErr
			} else {
				s.Err = "failed"
			}
		case StateCancelled:
			s.Err = "cancelled"
		case StateAborted:
			s.Err = "aborted"
		case StateQueued, StateRunning, StateSucceeded:
		}
	}
}

// defaultProgressPersistEvery is how often a running job's progress
// reaches the store at most. The bus carries every update as it happens;
// the store only has to survive a restart.
const defaultProgressPersistEvery = time.Second

// progressPersister writes a running job's progress to the store at most
// once per interval, from its own goroutine, so a slow or busy SQLite
// never stalls the job reporting progress. State transitions don't go
// through it: they are written synchronously.
type progressPersister struct {
	s       *Scheduler
	ctx     context.Context //nolint:containedctx // the job's context, for the store writes of its lifetime
	mu      sync.Mutex
	pending *Job
	quit    chan struct{}
	done    chan struct{}
}

func (s *Scheduler) newProgressPersister(ctx context.Context) *progressPersister {
	p := &progressPersister{s: s, ctx: ctx, quit: make(chan struct{}), done: make(chan struct{})}
	go p.run(s.progressPersistEvery)

	return p
}

// offer records j as the latest progress to write.
func (p *progressPersister) offer(j Job) {
	p.mu.Lock()
	p.pending = &j
	p.mu.Unlock()
}

func (p *progressPersister) run(every time.Duration) {
	defer close(p.done)
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-p.quit:
			return
		case <-t.C:
			p.mu.Lock()
			j := p.pending
			p.pending = nil
			p.mu.Unlock()
			if j != nil {
				p.s.persist(p.ctx, j)
			}
		}
	}
}

// stop ends the persister and waits for an in-flight write; progress not
// yet written is dropped, since the caller writes the final state next.
func (p *progressPersister) stop() {
	close(p.quit)
	<-p.done
}

func (s *Scheduler) persist(ctx context.Context, j *Job) bool {
	if err := s.store.Upsert(ctx, *j); err != nil {
		// Storage failure shouldn't kill the worker, but the operator
		// needs to know. The job continues; subscribers see the
		// in-memory state via the bus.
		s.logger.Error().Err(err).Stringer("job_id", j.ID).Str("state", string(j.State)).
			Msg("persist job state")

		return false
	}

	return true
}

const (
	defaultFinalRetryDelay = 100 * time.Millisecond
	finalWriteAttempts     = 5
)

// finish announces a job's final state and writes it, retrying a failed
// write: once the job leaves the live set the store is all that is left
// of it. Until then readers see the live snapshot.
func (s *Scheduler) finish(ctx context.Context, j *Job) {
	s.track(*j)
	saved := s.persist(ctx, j)
	s.bus.Publish(*j)
	for i, delay := 1, s.finalRetryDelay; !saved && i < finalWriteAttempts; i, delay = i+1, delay*2 {
		time.Sleep(delay)
		saved = s.persist(ctx, j)
	}
}

// persistAndPublish records a state transition in the live set, writes
// it to the store, then announces it. Readers prefer the live snapshot
// over the store's, so it moves first and is never behind the store.
func (s *Scheduler) persistAndPublish(ctx context.Context, j *Job) {
	s.track(*j)
	s.persist(ctx, j)
	s.bus.Publish(*j)
}

// track records j as its job's newest snapshot until run returns.
func (s *Scheduler) track(j Job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.cancels[j.ID]; ok {
		s.live[j.ID] = j
	}
}

// Live returns the newest snapshot of every job whose goroutine is
// still running: queued, running, or terminal while that state is
// being written, unless its inventory has a newer job.
func (s *Scheduler) Live() []Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Job, 0, len(s.live))
	for _, id := range s.liveByInventory {
		out = append(out, s.live[id])
	}

	return out
}

// LiveForInventory returns the newest snapshot of inv's job in Live, if
// it has one.
func (s *Scheduler) LiveForInventory(inv inventory.ID) (Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, ok := s.liveByInventory[inv]
	if !ok {
		return Job{}, false
	}
	j, ok := s.live[id]

	return j, ok
}

// lostJobMsg is the error of a stored job that never got its final
// state and that no run holds.
const lostJobMsg = "interrupted: the server lost track of this build"

// Settled returns the stored job j as it really is: one stored queued or
// running that this scheduler doesn't hold can never move again, so it
// is aborted.
func (s *Scheduler) Settled(ctx context.Context, store *Store, j Job) Job {
	if !j.State.IsLive() || s.holds(j.ID) {
		return j
	}
	// It may have finished since j was read.
	if again, err := store.Get(ctx, j.ID); err == nil {
		j = again
	}
	if j.State.IsLive() {
		j.State, j.Error = StateAborted, lostJobMsg
		closeOpenStages(&j, j.UpdatedAt, j.State, j.Error)
	}

	return j
}

func (s *Scheduler) holds(id ID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.cancels[id]

	return ok
}

func newJobID() (ID, error) {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("read random: %w", err)
	}

	return ID(hex.EncodeToString(b[:])), nil
}
