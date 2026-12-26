package handlers

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/rs/zerolog"
)

// RunFigures is what a run held when it was last loaded.
type RunFigures struct {
	// CostsMost is the storage class that costs most and its share of the
	// cost, "Standard 44%"; empty without a cost.
	CostsMost string
	// Unpriced are the classes with objects and no price, which the cost
	// leaves out.
	Unpriced  []string
	Objects   uint64
	Bytes     uint64
	CostMicro uint64
	// CostKnown: it holds a class with a price, or nothing; NoClasses:
	// the inventory has no StorageClass column.
	CostKnown bool
	NoClasses bool
}

func (f RunFigures) ObjectsH() templates.Quantity { return templates.Count(f.Objects) }
func (f RunFigures) SizeH() templates.Quantity    { return templates.Bytes(f.Bytes) }

func (f RunFigures) CostH() templates.Quantity {
	switch {
	case f.NoClasses:
		return templates.Quantity{Short: "unknown"}
	case !f.CostKnown:
		return templates.Quantity{Short: notPriced}
	}

	return templates.Cost(f.CostMicro)
}

// figures prices a run's totals; nil for a run never loaded.
func (h *Handlers) figures(t *inventory.RunTotals) *RunFigures {
	if t == nil {
		return nil
	}
	f := &RunFigures{Objects: t.ObjectCount, Bytes: t.TotalBytes, NoClasses: t.ObjectCount > 0 && len(t.Tiers) == 0}
	cost := pricing.ComputeMonthlyCost(t.Tiers, h.priceTable)
	f.CostMicro, f.Unpriced = cost.TotalMicrodollars, cost.Unpriced
	f.CostKnown = t.ObjectCount == 0 || h.prices.Priced(t.Tiers)
	top, most := "", uint64(0)
	for _, b := range t.Tiers {
		if c := cost.PerTierMicrodollars[b.TierID.Name()]; c > most {
			top, most = b.TierID.Name(), c
		}
	}
	if most > 0 {
		f.CostsMost = templates.TierLabel(top) + " " + wholeShare(most, f.CostMicro)
	}

	return f
}

// unpricedIn are the classes any of figures leaves out of its cost.
func unpricedIn(figures ...*RunFigures) []string {
	var out []string
	for _, f := range figures {
		if f != nil {
			out = append(out, f.Unpriced...)
		}
	}
	slices.Sort(out)

	return slices.Compact(out)
}

// RunChange is how a run's figures moved since an earlier run's.
type RunChange struct {
	Cost, Size, Objects templates.Change
}

func changeSince(before, after *RunFigures) RunChange {
	c := RunChange{
		Size:    templates.ChangeOf(before.Bytes, after.Bytes, templates.Bytes),
		Objects: templates.ChangeOf(before.Objects, after.Objects, templates.Count),
	}
	if before.CostKnown && after.CostKnown && !before.NoClasses && !after.NoClasses {
		c.Cost = templates.ChangeOf(before.CostMicro, after.CostMicro, templates.Cost)
	}

	return c
}

// RunView is one run of a configuration: its listing merged with the
// catalog's state, its latest job and what it held.
type RunView struct {
	inventory.MergedInventory

	LatestJob *jobs.Job
	// Figures is nil until the run was loaded once.
	Figures *RunFigures
	// Date and LongDate name the run among its configuration's.
	Date, LongDate       string
	AutoLoadBackoffUntil string
	// NoRoom says why a load by hand would be refused.
	NoRoom string
	// PrevLoaded is the loaded run of the configuration before this one.
	PrevLoaded           inventory.ID
	base                 templates.BasePath
	AutoLoadFailureCount uint32
	ByHand               bool
	UserUnloaded         bool
	// loadable: the server has a source to load runs from.
	loadable bool
}

// ManifestError is why the listing couldn't read the run's manifest.
func (v *RunView) ManifestError() string { return summarizeListingError(v.Inventory.Error) }

// CanLoad: a Load would find the run in S3.
func (v *RunView) CanLoad() bool {
	return v.loadable && v.Run != "" && v.State.CanLoad() && !v.Gone && !v.Busy()
}

// AutoLoadFailures is how often in a row loading it by itself failed.
func (v *RunView) AutoLoadFailures() int { return int(v.AutoLoadFailureCount) }

// RunLabel is the run's timestamp as people read it.
func (v *RunView) RunLabel() string { return humanfmt.RunTimestamp(v.Run) }

// DomID is the run's id made safe for HTML ids, so each control keeps one
// id across swaps and focus survives them.
func (v *RunView) DomID() string { return domID(string(v.CompositeID())) }

// Busy: a build is queued or running. A live job counts before the
// catalog flips the run to loading.
func (v *RunView) Busy() bool {
	return v.State.IsLoading() || (v.LatestJob != nil && v.LatestJob.State.IsLive())
}

// CanRetry: the last load failed or was cancelled.
func (v *RunView) CanRetry() bool { return v.State.IsError() || retryable(v.LatestJob) }

// retryable: j ended without its run loaded.
func retryable(j *jobs.Job) bool {
	return j != nil && j.State.IsTerminal() && j.State != jobs.StateSucceeded
}

// Cancelled: the run isn't loaded or building because its last build was
// cancelled.
func (v *RunView) Cancelled() bool {
	return !v.Busy() && !v.State.IsLoaded() && v.LatestJob != nil && v.LatestJob.State == jobs.StateCancelled
}

// ErrorText is why the run's last load failed, raw: the catalog's error,
// else the latest job's when it failed or was interrupted.
func (v *RunView) ErrorText() string {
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
func (v *RunView) ErrorSummary() string { return summarizeBuildError(v.ErrorText()) }

// Failed: the run isn't loaded or building because its last load failed.
func (v *RunView) Failed() bool {
	if v.Busy() || v.State.IsLoaded() {
		return false
	}

	return v.State.IsError() || (v.LatestJob != nil && (v.LatestJob.State == jobs.StateFailed || v.LatestJob.State == jobs.StateAborted))
}

// BrowseHref opens the run in Browse, compared with the loaded run
// before it.
func (v *RunView) BrowseHref() string {
	return v.base.BrowseLink(templates.BrowseView{Inventory: v.ConfigID(), Run: v.Run}, "")
}

// CompareHref compares the run with the loaded run before it; empty when
// there is none.
func (v *RunView) CompareHref() string {
	if v.PrevLoaded == "" || !v.State.IsLoaded() {
		return ""
	}

	return v.base.CompareLink(string(v.PrevLoaded), string(v.CompositeID()), "", "", false)
}

// LogHref opens the run's build log on its Runs page.
func (v *RunView) LogHref() string {
	return runsHref(v.base, v.ConfigID()) + "?" + url.Values{"log": {v.Run}}.Encode()
}

func runsHref(base templates.BasePath, config string) string { return base.Path("/runs/" + config) }

// domID makes s usable as an HTML id and in a CSS selector: letters,
// digits and '-' stay, every other byte becomes _xx (hex), so distinct
// inputs keep distinct ids.
func domID(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' {
			b.WriteByte(c)

			continue
		}
		fmt.Fprintf(&b, "_%02x", c)
	}

	return b.String()
}

// runView builds one run's view from its listing, the catalog's live
// state and its latest job (nil when it never had one).
func (h *Handlers) runView(v inventory.MergedInventory, job *jobs.Job) RunView {
	run := RunView{MergedInventory: v, LatestJob: job, base: h.base, loadable: h.discovery.Enabled()}
	if run.State == "" {
		run.State = inventory.StateNotLoaded
	}
	if info, ok := h.manager.Get(v.CompositeID()); ok {
		run.State = info.State
		run.Error = info.Error
		run.NodeCount = info.NodeCount
		run.Totals = info.Totals
		run.ByHand = info.Pinned
		run.UserUnloaded = !info.UserUnloadedAt.IsZero()
		// Failures of a configuration whose auto-load is off are history.
		if h.autoLoads(v.ConfigID()) {
			run.AutoLoadFailureCount = info.AutoLoadFailureCount
			if info.AutoLoadBackoffUntil.After(time.Now()) {
				run.AutoLoadBackoffUntil = templates.Timestamp(info.AutoLoadBackoffUntil)
			}
		}
	}
	run.Figures = h.figures(run.Totals)

	return run
}

// addFit says on a run that could be loaded whether a load by hand would
// be admitted.
func (h *Handlers) addFit(ctx context.Context, run *RunView) {
	if !run.CanLoad() {
		return
	}
	run.NoRoom = noRoom(h.discovery.Fit(ctx, run.Inventory))
}

// noRoom is why fit doesn't fit, or "".
func noRoom(fit inventory.LoadFit) string {
	need, free := humanfmt.BytesUint64(fit.NeedBytes), humanfmt.BytesUint64(fit.FreeBytes)
	switch {
	case fit.Fits:
		return ""
	case fit.VolumeShort:
		return fmt.Sprintf("Not enough disk to build it beside the runs it replaces: needs about %s, %s free. Unload a run first.", need, free)
	default:
		return fmt.Sprintf("Not enough index disk: needs about %s, %s free.", need, free)
	}
}

// autoLoads: the server loads config's new runs by itself.
func (h *Handlers) autoLoads(config string) bool {
	return h.autoLoadRunning && h.policies.For(config).AutoLoad
}

// configRuns is one configuration's runs, newest first; none when S3
// lists no completed run or, with ListError, couldn't list them.
type configRuns struct {
	SourceBucket, Name string
	ListError          string
	Runs               []RunView
}

func (c *configRuns) id() string { return c.SourceBucket + "/" + c.Name }

// since is the newest run with figures before runs[i], loaded or not.
func (c *configRuns) since(i int) *RunView {
	for j := i + 1; j < len(c.Runs); j++ {
		if c.Runs[j].Figures != nil {
			return &c.Runs[j]
		}
	}

	return nil
}

// newestLoaded is the index of the newest loaded run, or -1.
func (c *configRuns) newestLoaded() int {
	return slices.IndexFunc(c.Runs, func(r RunView) bool { return r.State.IsLoaded() && r.Figures != nil })
}

// knownRuns is every run S3 lists, the catalog holds or once held, and
// how the listing went. Without a source it is the catalog's.
func (h *Handlers) knownRuns(ctx context.Context) ([]inventory.MergedInventory, inventory.Listing) {
	if !h.discovery.Enabled() {
		return h.discovery.Past(nil, inventory.Listing{}), inventory.Listing{}
	}
	views, listing, err := h.discovery.Snapshot(ctx)
	if err != nil {
		zerolog.Ctx(ctx).Error().Err(err).Msg("discovery snapshot")
		listing.Err, listing.FailedAt = err, time.Now()
	}

	return append(views, h.discovery.Past(views, listing)...), listing
}

// groupRuns builds every run's view and groups them by configuration, in
// listing order. It also returns the source buckets whose configurations
// S3 couldn't list.
//
//nolint:gocritic // gocritic wants named returns, nonamedreturns forbids them
func (h *Handlers) groupRuns(ctx context.Context, views []inventory.MergedInventory) ([]configRuns, []string) {
	// One query for every run's latest job, not one per run.
	latest, err := h.latestJobs(ctx)
	if err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Msg("look up latest jobs")
	}
	groupIdx := map[string]int{}
	var groups []configRuns
	var failed []string
	for i := range views {
		v := &views[i]
		if v.Name == "" {
			failed = append(failed, v.SourceBucket)

			continue
		}
		idx, ok := groupIdx[v.ConfigID()]
		if !ok {
			idx = len(groups)
			groupIdx[v.ConfigID()] = idx
			groups = append(groups, configRuns{SourceBucket: v.SourceBucket, Name: v.Name})
		}
		if v.Run == "" {
			groups[idx].ListError = summarizeListingError(v.Inventory.Error)

			continue
		}
		var job *jobs.Job
		if j, ok := latest[v.CompositeID()]; ok {
			job = &j
		}
		groups[idx].Runs = append(groups[idx].Runs, h.runView(*v, job))
	}
	now := time.Now()
	for i := range groups {
		linkRuns(groups[i].Runs, now)
	}

	return groups, failed
}

// linkRuns orders one configuration's runs newest first (folder names are
// timestamps, so they sort as strings), names them, and points each at
// the loaded run before it.
func linkRuns(runs []RunView, now time.Time) {
	slices.SortStableFunc(runs, func(a, b RunView) int { return strings.Compare(b.Run, a.Run) })
	names := make([]string, len(runs))
	for i := range runs {
		names[i] = runs[i].Run
	}
	dates := newRunDates(now, names)
	var older inventory.ID
	for i := len(runs) - 1; i >= 0; i-- {
		r := &runs[i]
		r.Date, r.LongDate = dates.short(r.Run), dates.long(r.Run)
		r.PrevLoaded = older
		if r.State.IsLoaded() {
			older = r.CompositeID()
		}
	}
}
