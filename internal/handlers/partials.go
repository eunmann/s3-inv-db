package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/rs/zerolog"
)

// The run's actions. They answer without a body: scripts/live.js
// refreshes what shows the run once one succeeds.

// LoadDiscoveredRun submits a background build job: 202, or 204 when the
// run is already loaded or building. A run whose last build failed or
// was cancelled gets the new one as its next attempt.
func (h *Handlers) LoadDiscoveredRun(w http.ResponseWriter, r *http.Request) {
	src := pathParam(r, "src")
	id := pathParam(r, "id")
	run := pathParam(r, "run")

	disc, err := h.discovery.Find(r.Context(), src, id, run)
	if err != nil {
		respondFindError(w, r, err, src+"/"+id+"/"+run, "failed to find inventory", textError)

		return
	}
	if disc.ManifestKey == "" || disc.Run == "" {
		http.Error(w, "no completed run for this inventory", http.StatusNotFound)

		return
	}

	if err := h.discovery.PrepareDiscovered(r.Context(), disc); err != nil {
		respondManagerError(w, r, err, "prepare discovered inventory", textError)

		return
	}
	composite := disc.CompositeID()

	if info, ok := h.manager.Get(composite); ok && info.State == inventory.StateLoaded {
		w.WriteHeader(http.StatusNoContent)

		return
	}

	var opts []jobs.SubmitOption
	if last := h.latestJobOrNil(r.Context(), composite); retryable(last) {
		opts = append(opts, jobs.WithFollowOn(*last))
	}
	// The job context is intentionally independent of the request — a
	// build outlives the HTTP request that started it.
	err = h.submitDiscoveredLoadJob(r.Context(), composite, disc, opts...)
	switch {
	case errors.Is(err, jobs.ErrDuplicateInventory):
		w.WriteHeader(http.StatusNoContent)
	case err != nil:
		respondManagerError(w, r, err, "submit load job", textError)
	default:
		w.WriteHeader(http.StatusAccepted)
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

// PinDiscoveredRun sets the run's pin. Form body: pinned=true|false.
func (h *Handlers) PinDiscoveredRun(w http.ResponseWriter, r *http.Request) {
	src := pathParam(r, "src")
	name := pathParam(r, "id")
	run := pathParam(r, "run")
	composite := inventory.ID(src + "/" + name + "/" + run)
	r.Body = http.MaxBytesReader(w, r.Body, maxFormBodyBytes)
	if err := r.ParseForm(); err != nil {
		if bodyTooLarge(err) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)

			return
		}
		http.Error(w, "invalid form body", http.StatusBadRequest)

		return
	}
	pinned := parseBoolToggle(r.FormValue("pinned"))
	if err := h.manager.SetPinned(r.Context(), composite, pinned); err != nil {
		respondManagerError(w, r, err, "set pin", textError)

		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// RunGroupPartial renders one configuration's runs; ?older=1 adds the
// ones the page leaves out. 404 once nothing of it is listed.
func (h *Handlers) RunGroupPartial(w http.ResponseWriter, r *http.Request) {
	cfg := pathParam(r, "src") + "/" + pathParam(r, "name")
	views, _, err := h.discovery.Snapshot(r.Context())
	if err != nil {
		respondManagerError(w, r, err, "snapshot for run group", textError)

		return
	}
	views = slices.DeleteFunc(views, func(v inventory.MergedInventory) bool { return v.Name == "" || v.ConfigID() != cfg })
	older := map[string]bool{cfg: r.URL.Query().Get("older") != ""}
	groups, _ := h.buildInventoryGroups(r.Context(), views, older)
	if len(groups) == 0 {
		http.Error(w, "this inventory is no longer listed", http.StatusNotFound)

		return
	}
	groups[0].Partial = true
	h.renderHTMLPartial(w, r, "run_group.html", "render run group", groups[0])
}

// DiscoveredRowView is one run's row: its discovery entry merged with
// the catalog's state, its latest job, and for a loaded run what it
// holds. The handlers set Stats, IsLatest and PrevLoaded from the run's
// place among its configuration's runs.
type DiscoveredRowView struct {
	inventory.MergedInventory

	LatestJob            *jobs.Job
	Stats                *RunStats
	AutoLoadBackoffUntil string
	// PrevLoaded is the loaded run of the same configuration just
	// before this one: what "Compare with previous" diffs against.
	PrevLoaded inventory.ID
	// base is the URL prefix BrowseHref and CompareHref are under.
	base                 templates.BasePath
	AutoLoadFailureCount uint32
	Pinned               bool
	UserUnloaded         bool
	IsLatest             bool
	// Unavailable says why the run can't be loaded: S3 didn't answer for it.
	Unavailable string
}

// ManifestError is why the listing couldn't read the run's manifest.
func (v DiscoveredRowView) ManifestError() string { return summarizeListingError(v.Inventory.Error) }

// CanLoad: a Load would find the run in S3.
func (v DiscoveredRowView) CanLoad() bool {
	return v.Run != "" && v.State.CanLoad() && !v.Gone && v.Unavailable == "" && !v.Busy()
}

// RunActions is a run's buttons: its row's, the drawer's or a dashboard
// card's, whose ids start with ID so focus survives a refresh.
type RunActions struct {
	DiscoveredRowView

	ID string
}

// Actions is the run's buttons under id.
func (v DiscoveredRowView) Actions(id string) RunActions { return RunActions{v, id} }

// RunLabel is the run's timestamp as people read it.
func (v DiscoveredRowView) RunLabel() string { return humanfmt.RunTimestamp(v.Run) }

// StateName is State as the template's state helpers take it.
func (v DiscoveredRowView) StateName() string { return string(v.State) }

// DomID is the run's id made safe for HTML ids, so each action button
// keeps one id across swaps and focus survives them.
func (v DiscoveredRowView) DomID() string { return domID(string(v.CompositeID())) }

// Busy: a build is queued or running. A live job counts before the
// catalog flips the run to loading.
func (v DiscoveredRowView) Busy() bool {
	return v.State.IsLoading() || (v.LatestJob != nil && v.LatestJob.State.IsLive())
}

// CanRetry: the latest job ended failed, aborted or cancelled.
func (v DiscoveredRowView) CanRetry() bool { return retryable(v.LatestJob) }

// retryable: j ended without its run loaded.
func retryable(j *jobs.Job) bool {
	return j != nil && j.State.IsTerminal() && j.State != jobs.StateSucceeded
}

// Cancelled: the run isn't loaded or building because its last build was
// cancelled.
func (v DiscoveredRowView) Cancelled() bool {
	return !v.Busy() && !v.State.IsLoaded() && v.LatestJob != nil && v.LatestJob.State == jobs.StateCancelled
}

// ErrorText is why the run's last load failed, raw: the catalog's error,
// else the latest job's when it failed or was interrupted.
func (v DiscoveredRowView) ErrorText() string {
	if v.Busy() || v.State.IsLoaded() {
		return ""
	}
	if v.Error != "" {
		return v.Error
	}
	if j := v.LatestJob; j != nil && (j.State == jobs.StateFailed || j.State == jobs.StateAborted) {
		return j.Error
	}

	return ""
}

// ErrorSummary is ErrorText as one sentence.
func (v DiscoveredRowView) ErrorSummary() string { return summarizeBuildError(v.ErrorText()) }

// Failed: the run isn't loaded or building because its last load failed.
func (v DiscoveredRowView) Failed() bool {
	if v.Busy() || v.State.IsLoaded() {
		return false
	}

	return v.State.IsError() || (v.LatestJob != nil && (v.LatestJob.State == jobs.StateFailed || v.LatestJob.State == jobs.StateAborted))
}

// prominent rows stay visible on the inventories page; the rest of a
// configuration's runs collapse under "Show N older runs".
func (v DiscoveredRowView) prominent() bool {
	return v.IsLatest || v.Gone || v.State.IsLoaded() || v.Busy() || v.Failed()
}

// BrowseHref opens the run in Browse.
func (v DiscoveredRowView) BrowseHref() string { return browseHref(v.base, v.CompositeID()) }

// CompareHref compares the run with the loaded run before it, or opens
// Compare with this run chosen when there is none.
func (v DiscoveredRowView) CompareHref() string {
	if v.PrevLoaded != "" {
		return compareHref(v.base, v.PrevLoaded, v.CompositeID())
	}

	return compareHref(v.base, v.CompositeID(), "")
}

// rowView builds one run's row from its discovery entry, the catalog's
// live state and its latest job (nil when it never had one).
func (h *Handlers) rowView(v inventory.MergedInventory, job *jobs.Job) DiscoveredRowView {
	row := DiscoveredRowView{MergedInventory: v, LatestJob: job, base: h.base}
	if row.State == "" {
		row.State = inventory.StateNotLoaded
	}
	info, ok := h.manager.Get(v.CompositeID())
	if !ok {
		return row
	}
	row.State = info.State
	row.Error = info.Error
	row.NodeCount = info.NodeCount
	row.HasTierData = info.HasTierData
	row.Pinned = info.Pinned
	row.UserUnloaded = !info.UserUnloadedAt.IsZero()
	row.AutoLoadFailureCount = info.AutoLoadFailureCount
	if info.AutoLoadBackoffUntil.After(time.Now()) {
		row.AutoLoadBackoffUntil = templates.Timestamp(info.AutoLoadBackoffUntil)
	}

	return row
}

// addStats reads a loaded row's root totals. A run evicted since its
// state was read shows none.
func (h *Handlers) addStats(ctx context.Context, row *DiscoveredRowView) {
	if row.Run == "" || !row.State.IsLoaded() {
		return
	}
	s, err := h.runStats(row.CompositeID(), false)
	if err != nil {
		if !errors.Is(err, inventory.ErrNotLoaded) && !errors.Is(err, inventory.ErrNotFound) {
			zerolog.Ctx(ctx).Warn().Err(err).Stringer("id", row.CompositeID()).Msg("read run totals")
		}

		return
	}
	row.Stats = &s
}

// placeRowAmong sets what the row's place among its configuration's runs
// decides: the Latest mark and Compare with previous.
func placeRowAmong(views []inventory.MergedInventory, row *DiscoveredRowView) {
	cfg := row.ConfigID()
	runs := make([]DiscoveredRowView, 0, 8)
	runs = append(runs, *row)
	for i := range views {
		if views[i].Run != row.Run && views[i].ConfigID() == cfg {
			runs = append(runs, DiscoveredRowView{MergedInventory: views[i]})
		}
	}
	sortRunsNewestFirst(runs)
	linkRuns(runs)
	for i := range runs {
		if runs[i].Run == row.Run {
			row.IsLatest, row.PrevLoaded = runs[i].IsLatest, runs[i].PrevLoaded

			return
		}
	}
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
		// the drawer's per-stage timeline populates in real time. Close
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
