// Package loadcontrol orchestrates one load lifecycle — plan, evict,
// reserve, build, release — for both manual and auto loads.
package loadcontrol

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/eunmann/s3-inv-db/internal/budget"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexstore"
	"github.com/eunmann/s3-inv-db/pkg/s3fetch"
	"github.com/rs/zerolog"
)

// tokenCounter is incremented per Load to guarantee unique reservation
// tokens even when two forced loads of the same id race within 1ns.
//
//nolint:gochecknoglobals // monotonic per-process counter; no shared state to leak across tests
var tokenCounter atomic.Uint64

// BudgetRefusedError carries the planner's verdict to the UI.
type BudgetRefusedError struct {
	Plan budget.Plan
}

func (e *BudgetRefusedError) Error() string {
	return "load refused by disk-budget planner: " + e.Plan.Refusal
}

// Gate orchestrates one load lifecycle.
type Gate struct {
	manager *inventory.Catalog
	tracker *budget.Tracker
	planner *budget.Planner
	// admit serializes plan, evict and reserve (not the build), so two
	// loads never plan against the same free space and evict for a
	// reservation one of them then can't get.
	admit sync.Mutex
	// retiring counts, per run, the in-flight loads that retire it once
	// they succeed. Guarded by admit.
	retiring map[inventory.ID]int
	// inFlight holds each admitted load until it settles or fails, by
	// reservation token. Guarded by admit.
	inFlight map[string]admitted
	// measured holds the built size of each run retracted for not
	// fitting, so loading it again reserves that, not the estimate that
	// fell short, and is refused before it builds. Guarded by measuredMu,
	// taken after admit.
	measured   map[inventory.ID]uint64
	measuredMu sync.Mutex
}

// admitted is a load being built.
type admitted struct {
	run    inventory.ID
	claims []inventory.ID // what it evicts once built
}

// New constructs a Gate. The tracker's used bytes must come from the
// catalog (Catalog.LoadedBytes); the gate never adjusts them itself.
func New(manager *inventory.Catalog, tracker *budget.Tracker, planner *budget.Planner) *Gate {
	return &Gate{
		manager:  manager,
		tracker:  tracker,
		planner:  planner,
		retiring: make(map[inventory.ID]int),
		inFlight: make(map[string]admitted),
		measured: make(map[inventory.ID]uint64),
	}
}

// Load plans, reserves, builds, settles at the built size, then retires
// the runs past retention the load didn't need the disk of. A pinned
// load evicts for its disk before it builds; an auto-load only once its
// index is built, so a run that can't be built never costs a loaded one.
// Returns *BudgetRefusedError when the planner refuses, before the build
// or once the built index proves too big, and opts.Force is false.
func (g *Gate) Load(ctx context.Context, id inventory.ID, build inventory.BuildFunc, opts inventory.GatedLoadOptions) error {
	plan, token, err := g.admitLoad(ctx, id, opts)
	if err != nil {
		return err
	}
	defer g.tracker.Release(token)
	defer g.unmark(token, plan.AfterLoad)
	if opts.Admitted != nil {
		opts.Admitted()
	}

	var loadErr error
	if opts.Pin {
		loadErr = g.manager.LoadWith(ctx, id, build)
	} else {
		loadErr = g.manager.AutoLoad(ctx, id, build)
	}
	if loadErr != nil {
		return fmt.Errorf("load %s: %w", id, loadErr)
	}
	if err := g.settle(ctx, id, token, plan, opts); err != nil {
		return err
	}
	// Retention evictions wait for a successful load, so a failed build
	// never leaves the configuration a run short. They are chosen now:
	// other loads of the configuration may have finished since the plan.
	if opts.Pin {
		return nil
	}
	for _, victim := range g.planner.Retire(id, g.manager.List()) {
		if err := g.evict(ctx, victim); err != nil {
			zerolog.Ctx(ctx).Warn().Err(err).Stringer("id", victim).Msg("retire run past retention")
		}
	}

	return nil
}

// Fit says whether a load by hand of a run estimated at estimate bytes
// would be admitted now.
func (g *Gate) Fit(id inventory.ID, estimate uint64) (inventory.LoadFit, error) {
	estimate = max(estimate, g.measuredSize(id))
	g.admit.Lock()
	defer g.admit.Unlock()
	plan, err := g.planner.Plan(budget.Input{
		Target:        id,
		EstimateBytes: estimate,
		All:           g.manager.List(),
		Pinned:        true,
		InFlight:      g.inFlightLocked(),
		Claimed:       g.claimedLocked(),
	})
	fit := inventory.LoadFit{NeedBytes: estimate, FreeBytes: plan.FreeBytes, Fits: plan.Fits()}
	if _, refused := errors.AsType[*budget.PlannerRefusedError](err); err != nil && !refused {
		return fit, fmt.Errorf("plan: %w", err)
	}

	return fit, nil
}

func (g *Gate) measuredSize(id inventory.ID) uint64 {
	g.measuredMu.Lock()
	defer g.measuredMu.Unlock()

	return g.measured[id]
}

// setMeasured records id's built size; 0 forgets it.
func (g *Gate) setMeasured(id inventory.ID, size uint64) {
	g.measuredMu.Lock()
	defer g.measuredMu.Unlock()
	if size == 0 {
		delete(g.measured, id)

		return
	}
	g.measured[id] = size
}

// admitLoad plans, evicts what a pinned load needs the disk of, and
// reserves the estimate, all under one lock. An auto-load claims the runs
// instead. It returns the plan and the reservation token to release after
// the build.
func (g *Gate) admitLoad(ctx context.Context, id inventory.ID, opts inventory.GatedLoadOptions) (budget.Plan, string, error) {
	g.admit.Lock()
	defer g.admit.Unlock()

	opts.EstimateBytes = max(opts.EstimateBytes, g.measuredSize(id))
	plan, err := g.planner.Plan(budget.Input{
		Target:        id,
		EstimateBytes: opts.EstimateBytes,
		All:           g.manager.List(),
		Pinned:        opts.Pin,
		Auto:          !opts.Pin,
		Retiring:      g.retiringLocked(),
		InFlight:      g.inFlightLocked(),
		Claimed:       g.claimedLocked(),
	})
	if refused, ok := errors.AsType[*budget.PlannerRefusedError](err); ok {
		if !opts.Force {
			return plan, "", &BudgetRefusedError{Plan: refused.Plan}
		}
	} else if err != nil {
		return plan, "", fmt.Errorf("plan: %w", err)
	}

	load := admitted{run: id}
	var claim budget.Claim
	if opts.Pin {
		for _, victim := range plan.Evict {
			if err := g.evict(ctx, victim); err != nil {
				return plan, "", err
			}
		}
	} else {
		load.claims = plan.Evict
		claim = budget.Claim{Runs: plan.Evict, Bytes: plan.FreedBytes}
	}

	token := fmt.Sprintf("%s-%d", id, tokenCounter.Add(1))
	if err := g.tracker.Reserve(token, id, opts.EstimateBytes, claim); err != nil {
		if errors.Is(err, budget.ErrOverBudget) && !opts.Force {
			return plan, "", &BudgetRefusedError{Plan: plan}
		}
		if !opts.Force {
			return plan, "", fmt.Errorf("reserve: %w", err)
		}
	}

	for _, victim := range plan.AfterLoad {
		g.retiring[victim]++
	}
	g.inFlight[token] = load

	return plan, token, nil
}

// retiringLocked returns the runs in-flight loads retire. Caller holds
// admit.
func (g *Gate) retiringLocked() map[inventory.ID]bool {
	retiring := make(map[inventory.ID]bool, len(g.retiring))
	for victim := range g.retiring {
		retiring[victim] = true
	}

	return retiring
}

// inFlightLocked returns the runs being built. Caller holds admit.
func (g *Gate) inFlightLocked() map[inventory.ID]bool {
	runs := make(map[inventory.ID]bool, len(g.inFlight))
	for _, load := range g.inFlight {
		runs[load.run] = true
	}

	return runs
}

// claimedLocked returns the runs in-flight loads evict once built. Caller
// holds admit.
func (g *Gate) claimedLocked() map[inventory.ID]bool {
	claimed := map[inventory.ID]bool{}
	for _, load := range g.inFlight {
		for _, id := range load.claims {
			claimed[id] = true
		}
	}

	return claimed
}

// settle swaps the load's reservation for its built index, which the
// catalog now counts at its measured size, and evicts for the disk it
// takes: what an auto-load planned to evict, and whatever an estimate
// that fell short leaves over the cap. An index that can't be made to fit
// under the cap is retracted, unless forced.
func (g *Gate) settle(ctx context.Context, id inventory.ID, token string, admission budget.Plan, opts inventory.GatedLoadOptions) error {
	g.admit.Lock()
	defer g.admit.Unlock()
	g.tracker.Release(token)
	delete(g.inFlight, token)
	g.setMeasured(id, 0)
	over := g.tracker.Over()
	if !opts.Pin && len(admission.Evict) > 0 {
		info, _ := g.manager.Get(id)
		// The headroom absorbs what the index outgrew its estimate by.
		outgrown := info.IndexBytes - min(info.IndexBytes, admission.EstimateBytes)
		short := g.tracker.Short()
		if need := max(over, short-min(short, outgrown)); need > over {
			// Refused, the index may still fit in the headroom.
			if plan, err := g.planSettled(id, need, opts); err == nil {
				g.evictSettled(ctx, plan)

				return nil
			}
		}
	}
	if over == 0 {
		return nil
	}
	plan, err := g.planSettled(id, over, opts)
	if _, refused := errors.AsType[*budget.PlannerRefusedError](err); refused && !opts.Force {
		return g.retract(ctx, id, over, plan)
	} else if err != nil && !refused {
		return fmt.Errorf("plan: %w", err)
	}
	g.evictSettled(ctx, plan)

	return nil
}

// planSettled plans the evictions that free need bytes for id's built
// index: disk only, as its retention was planned at admission, but runs
// past it go first. Caller holds admit.
func (g *Gate) planSettled(id inventory.ID, need uint64, opts inventory.GatedLoadOptions) (budget.Plan, error) {
	all := g.manager.List()
	retiring := g.retiringLocked()
	if !opts.Pin {
		for _, victim := range g.planner.Retire(id, all) {
			retiring[victim] = true
		}
	}
	plan, err := g.planner.Plan(budget.Input{
		Target:        id,
		EstimateBytes: need,
		All:           all,
		Pinned:        true,
		Settling:      true,
		Auto:          !opts.Pin,
		Retiring:      retiring,
		InFlight:      g.inFlightLocked(),
		Claimed:       g.claimedLocked(),
	})
	if err != nil {
		return plan, fmt.Errorf("settle %s: %w", id, err)
	}

	return plan, nil
}

func (g *Gate) evictSettled(ctx context.Context, plan budget.Plan) {
	for _, victim := range plan.Evict {
		if err := g.evict(ctx, victim); err != nil {
			zerolog.Ctx(ctx).Warn().Err(err).Stringer("id", victim).Msg("evict for a built index")
		}
	}
}

// retract unloads id, whose built index is over the cap by over bytes
// that evictions can't free. Caller holds admit.
func (g *Gate) retract(ctx context.Context, id inventory.ID, over uint64, plan budget.Plan) error {
	info, _ := g.manager.Get(id)
	if err := g.manager.Retract(ctx, id); err != nil {
		return fmt.Errorf("retract %s: %w", id, err)
	}
	g.setMeasured(id, info.IndexBytes)
	plan.Refusal = fmt.Sprintf("the built index is %d bytes, %d over the disk budget: %s", info.IndexBytes, over, plan.Refusal)

	return &BudgetRefusedError{Plan: plan}
}

// unmark drops an ended load and its claim on its AfterLoad runs.
func (g *Gate) unmark(token string, victims []inventory.ID) {
	g.admit.Lock()
	defer g.admit.Unlock()
	delete(g.inFlight, token)
	for _, victim := range victims {
		g.retiring[victim]--
		if g.retiring[victim] <= 0 {
			delete(g.retiring, victim)
		}
	}
}

// evict unloads victim, which deletes its index. A run already unloaded or
// removed by someone else, or loaded by hand since planning, frees nothing and
// isn't an error: the reservation that follows refuses a load the space
// is then short for.
func (g *Gate) evict(ctx context.Context, victim inventory.ID) error {
	err := g.manager.EvictForBudget(ctx, victim)
	switch {
	case errors.Is(err, inventory.ErrInvalidState), errors.Is(err, inventory.ErrNotFound), errors.Is(err, inventory.ErrPinned):
		return nil
	case err != nil:
		return fmt.Errorf("evict %s: %w", victim, err)
	}

	return nil
}

// ManifestSizer implements inventory.ManifestSizeFunc over an
// s3fetch.Client. Caches nothing — the manifest is small JSON and
// fetched once per load attempt.
type ManifestSizer struct {
	client *s3fetch.Client
}

// NewManifestSizer returns a ManifestSizer that fetches via client.
func NewManifestSizer(client *s3fetch.Client) *ManifestSizer {
	return &ManifestSizer{client: client}
}

// IndexSize returns the on-disk size of the published index whose
// manifest is at key: what loading it takes, exactly.
func (s *ManifestSizer) IndexSize(ctx context.Context, bucket, key string) (inventory.ManifestSize, error) {
	prefix, ok := strings.CutSuffix(key, format.ManifestFile)
	if !ok {
		return inventory.ManifestSize{}, fmt.Errorf("%w: %q is not a manifest key", errNotManifestKey, key)
	}
	m, err := indexstore.New(s.client.Raw(), bucket).ReadManifest(ctx, prefix)
	if err != nil {
		return inventory.ManifestSize{}, fmt.Errorf("read index manifest: %w", err)
	}

	return inventory.ManifestSize{FileFormat: inventory.IndexFileFormat, DataBytes: m.TotalBytes()}, nil
}

// errNotManifestKey is returned for a key that doesn't end in
// manifest.json.
var errNotManifestKey = errors.New("not a manifest key")

// InventorySize returns the file format and data-file total of the
// inventory manifest at key.
func (s *ManifestSizer) InventorySize(ctx context.Context, bucket, key string) (inventory.ManifestSize, error) {
	m, err := s.client.FetchManifest(ctx, bucket, key)
	if err != nil {
		return inventory.ManifestSize{}, fmt.Errorf("fetch manifest: %w", err)
	}
	var total uint64
	for _, f := range m.Files {
		if f.Size > 0 {
			total += uint64(f.Size)
		}
	}

	return inventory.ManifestSize{FileFormat: m.FileFormat, DataBytes: total}, nil
}
