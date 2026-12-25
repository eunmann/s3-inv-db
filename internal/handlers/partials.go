package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/rs/zerolog"
)

// The run's actions. They answer without a body: scripts/live.js
// refreshes what shows the run once one succeeds.

// LoadDiscoveredRun submits a background build job: 202, or 204 when the
// run is already loaded or building. A run whose last build failed or
// was cancelled gets the new one as its next attempt.
func (h *Handlers) LoadDiscoveredRun(w http.ResponseWriter, r *http.Request) {
	id := inventory.ID(pathParam(r, "src") + "/" + pathParam(r, "id") + "/" + pathParam(r, "run"))
	switch err := h.buildRun(r.Context(), id, nil); {
	case errors.Is(err, errRunLoaded), errors.Is(err, jobs.ErrDuplicateInventory):
		w.WriteHeader(http.StatusNoContent)
	case err != nil:
		respondBuildRunError(w, r, err, id, textError)
	default:
		w.WriteHeader(http.StatusAccepted)
	}
}

var (
	// ErrRunLoaded: buildRun has nothing to do.
	errRunLoaded = errors.New("the run is already loaded")
	// ErrNoCompletedRun: S3 holds no manifest for the run.
	errNoCompletedRun = errors.New("no completed run for this inventory")
	errFindRun        = errors.New("find run")
)

// buildRun starts the background build of a run in S3, as the next
// attempt after prev, or after the run's last build if that failed or was
// cancelled. Jobs.ErrDuplicateInventory says one is already under way.
// The build outlives the request that started it.
func (h *Handlers) buildRun(ctx context.Context, id inventory.ID, prev *jobs.Job) error {
	parts := id.Split()
	disc, err := h.discovery.Find(ctx, parts.Source, parts.Inventory, parts.Run)
	if err != nil {
		return fmt.Errorf("%w: %w", errFindRun, err)
	}
	if disc.ManifestKey == "" || disc.Run == "" {
		return errNoCompletedRun
	}
	if err := h.discovery.PrepareDiscovered(ctx, disc); err != nil {
		return fmt.Errorf("prepare discovered inventory: %w", err)
	}
	composite := disc.CompositeID()
	if info, ok := h.manager.Get(composite); ok && info.State == inventory.StateLoaded {
		return errRunLoaded
	}
	if prev == nil {
		prev = h.latestJobOrNil(ctx, composite)
	}
	var opts []jobs.SubmitOption
	if retryable(prev) {
		opts = append(opts, jobs.WithFollowOn(*prev))
	}

	return h.submitDiscoveredLoadJob(ctx, composite, disc, opts...)
}

// respondBuildRunError answers buildRun's error through write.
func respondBuildRunError(w http.ResponseWriter, r *http.Request, err error, id inventory.ID, write errorWriter) {
	switch {
	case errors.Is(err, errFindRun):
		respondFindError(w, r, err, id.String(), "failed to find inventory", write)
	case errors.Is(err, errNoCompletedRun):
		write(w, http.StatusNotFound, err.Error())
	case errors.Is(err, errRunLoaded):
		write(w, http.StatusConflict, err.Error())
	default:
		respondManagerError(w, r, err, "build discovered run", write)
	}
}

// CancelJob cancels an in-flight job by ID. 404 if not currently live.
func (h *Handlers) CancelJob(w http.ResponseWriter, r *http.Request) {
	id := jobs.ID(pathParam(r, "id"))
	if err := h.jobMgr.Cancel(id); err != nil {
		WriteJSONError(w, http.StatusNotFound, "this job is no longer running")

		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// UnloadDiscoveredRun closes the run's index and deletes its files.
func (h *Handlers) UnloadDiscoveredRun(w http.ResponseWriter, r *http.Request) {
	src := pathParam(r, "src")
	name := pathParam(r, "id")
	run := pathParam(r, "run")
	composite := inventory.ID(src + "/" + name + "/" + run)
	if err := h.manager.Unload(r.Context(), composite); err != nil {
		respondManagerError(w, r, err, "unload inventory", textError)

		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// latestJobOrNil is latestJob with no job, or a failed lookup (logged),
// as nil.
func (h *Handlers) latestJobOrNil(ctx context.Context, inv inventory.ID) *jobs.Job {
	j, err := h.latestJob(ctx, inv)
	switch {
	case err == nil:
		return &j
	case errors.Is(err, jobs.ErrStoreNotFound):
	default:
		zerolog.Ctx(ctx).Warn().Err(err).Stringer("composite", inv).Msg("look up latest job")
	}

	return nil
}

// latestJob returns inv's newest job: the scheduler's in-memory snapshot
// while it holds one, since the store's copy trails live progress by up
// to a second, else the stored one.
func (h *Handlers) latestJob(ctx context.Context, inv inventory.ID) (jobs.Job, error) {
	if j, ok := h.jobMgr.LiveForInventory(inv); ok {
		return j, nil
	}
	j, err := h.jobStore.LatestForInventory(ctx, inv)
	if err != nil {
		return jobs.Job{}, fmt.Errorf("latest job for %s: %w", inv, err)
	}

	return h.jobMgr.Settled(ctx, h.jobStore, j), nil
}

// latestJobs is latestJob for every inventory at once: one store query,
// overlaid with the live snapshots.
func (h *Handlers) latestJobs(ctx context.Context) (map[inventory.ID]jobs.Job, error) {
	latest, err := h.jobStore.LatestByInventory(ctx)
	if latest == nil {
		latest = make(map[inventory.ID]jobs.Job)
	}
	for id := range latest {
		latest[id] = h.jobMgr.Settled(ctx, h.jobStore, latest[id])
	}
	live := h.jobMgr.Live()
	for i := range live {
		latest[live[i].InventoryID] = live[i]
	}
	if err != nil {
		return latest, fmt.Errorf("latest jobs: %w", err)
	}

	return latest, nil
}

// submitDiscoveredLoadJob registers a background build job for one
// discovered run. The job context is owned by jobs.Scheduler and is
// intentionally independent of any request context — a build outlives
// the HTTP request that started it. The parent ctx only plumbs through
// logger/values via context.WithoutCancel inside jobs.Scheduler.Submit.
func (h *Handlers) submitDiscoveredLoadJob(parent context.Context, composite inventory.ID, disc inventory.Inventory, opts ...jobs.SubmitOption) error {
	_, err := h.jobMgr.Submit(parent, composite, jobs.KindBuild, func(ctx context.Context, report func(jobs.Update)) error {
		// Recorder bridges extsort pipeline events to Update.Stages so
		// the build log's steps fill in as they run. Close
		// drains the subscription before the work returns so the
		// scheduler's terminal report can't race the drainer.
		recorder := jobs.NewRecorder(report)
		defer recorder.Close()

		return h.discovery.LoadWith(ctx, disc, recorder.OnProgress, recorder.Bus())
	}, opts...)
	if err != nil {
		return fmt.Errorf("submit build job: %w", err)
	}

	return nil
}
