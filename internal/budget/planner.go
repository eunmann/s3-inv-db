package budget

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/eunmann/s3-inv-db/internal/inventory"
)

// ErrTargetIDFormat is returned by Plan when the target inventory ID
// isn't the expected three-part "<source>/<inventory>/<run>" shape.
var ErrTargetIDFormat = errors.New("target id is not a 3-part inventory ID")

// PlannerRefusedError is returned by Plan when the resulting plan does
// not fit. Plan.Refusal carries the human-readable reason (preserved
// for callers that format it directly); Plan is the full verdict.
type PlannerRefusedError struct {
	Plan Plan
}

func (e *PlannerRefusedError) Error() string {
	return "disk-budget planner refused: " + e.Plan.Refusal
}

// Why an auto-load that could only fit by unloading runs auto-load keeps
// is refused: one is in the refusal.
const (
	KeptOtherReason = "auto-load does not unload the newest run of another configuration"
	KeptOwnReason   = "auto-load does not unload a newer run of the same configuration"
)

// BothOnDiskReason is in the refusal of a load by hand that would fit the
// budget but not the volume.
const BothOnDiskReason = "the runs it replaces stay loaded until its index is built"

// Plan is the eviction plan for a pending load.
type Plan struct {
	Refusal string
	// Evict is what must come out for the disk the load needs. Runs past
	// the configuration's retention go first, since they leave anyway,
	// then the least recently used.
	Evict []inventory.ID
	// AfterLoad is what the load is expected to retire once it succeeds:
	// runs past the configuration's retention whose disk the build doesn't
	// need. Planner.Retire picks the actual runs then.
	AfterLoad []inventory.ID
	// FreedBytes is what Evict frees.
	FreedBytes uint64
	// FreeBytes is what is free once Evict is out, of the need when
	// settling.
	FreeBytes     uint64
	EstimateBytes uint64
}

// Fits reports whether the plan makes room (Refusal is empty).
func (p Plan) Fits() bool { return p.Refusal == "" }

// Planner produces eviction plans honouring each configuration's
// retention and the Tracker's remaining capacity. A run loaded by hand is
// never evicted.
type Planner struct {
	tracker  *Tracker
	policies inventory.Policies
}

// NewPlanner constructs a planner.
func NewPlanner(tracker *Tracker, policies inventory.Policies) *Planner {
	return &Planner{tracker: tracker, policies: policies}
}

// Input is one load the planner is asked to fit.
type Input struct {
	Target        inventory.ID
	All           []inventory.Info
	EstimateBytes uint64
	// Pinned marks a manual load. Pinned runs don't count toward
	// retention, so a pinned load evicts for disk only: evicting an
	// auto-loaded run for retention would make the auto-loader rebuild
	// it on its next tick.
	Pinned bool
	// Auto marks a load the auto-loader started. It evicts nothing the
	// auto-loader would load again, or two configurations sharing a cap
	// that fits one would evict each other's runs forever.
	Auto bool
	// Retiring marks runs other in-flight loads retire once they
	// succeed. They leave anyway, so they are the first to go for disk
	// before any run worth keeping.
	Retiring map[inventory.ID]bool
	// InFlight marks the runs of other loads not yet settled.
	InFlight map[inventory.ID]bool
	// Claimed marks the runs other loads evict once built. They free
	// nothing for this one.
	Claimed map[inventory.ID]bool
	// Settling marks a target whose index is already counted:
	// EstimateBytes is what must be freed for it.
	Settling bool
}

// spokenFor reports whether evicting id would free nothing now.
func (in *Input) spokenFor(id inventory.ID) bool {
	return in.InFlight[id] || in.Claimed[id]
}

// Plan computes the eviction plan for in.
func (p *Planner) Plan(in Input) (Plan, error) {
	if in.EstimateBytes == 0 {
		return Plan{EstimateBytes: 0}, nil
	}
	if p.tracker.Cap() == 0 {
		return Plan{EstimateBytes: in.EstimateBytes}, nil
	}
	tp := in.Target.Split()
	if !tp.OK {
		return Plan{}, fmt.Errorf("%w: %q", ErrTargetIDFormat, in.Target)
	}
	retention := p.policies.For(configOf(in.Target)).Keep

	pool := p.candidates(in)
	candidates := pool.eligible

	// Runs past this configuration's retention leave either way: first
	// for any disk the load needs now, the rest once it succeeded.
	var retire []inventory.Info
	if !in.Pinned {
		retire = pastRetention(in.All, in.Target, retention)
		retire = slices.DeleteFunc(retire, func(info inventory.Info) bool { return in.spokenFor(info.ID) })
		for i := range retire {
			candidates = drop(candidates, retire[i].ID)
		}
	}
	plan := Plan{EstimateBytes: in.EstimateBytes}
	need := in.EstimateBytes
	if !in.Settling {
		need += p.tracker.Short()
		need -= min(need, p.tracker.Available())
	}
	take := func(c *inventory.Info) {
		plan.Evict = append(plan.Evict, c.ID)
		plan.FreedBytes += c.IndexBytes
		need -= min(need, c.IndexBytes)
	}
	for i := range retire {
		if need == 0 {
			plan.AfterLoad = append(plan.AfterLoad, retire[i].ID)

			continue
		}
		take(&retire[i])
	}

	// If still short, evict across configs: runs other loads retire
	// first, then in LRU order.
	if need > 0 {
		sortForEviction(candidates, in.Retiring)
		for i := range candidates {
			if need == 0 {
				break
			}
			take(&candidates[i])
		}
	}

	plan.FreeBytes = plan.FreedBytes
	if !in.Settling {
		plan.FreeBytes = p.free(plan)
	}
	if need > 0 {
		// Couldn't make enough room out of evictable runs.
		switch {
		case pool.kept != "":
			plan.Refusal = fmt.Sprintf(
				"need %d bytes but only %d available, and %s; unload a run or raise --max-index-disk",
				in.EstimateBytes, plan.FreeBytes, pool.kept)
		case pool.claimed:
			plan.Refusal = fmt.Sprintf(
				"need %d bytes but only %d available while another load replaces the runs this one could; try again once it ends, unload a run or raise --max-index-disk",
				in.EstimateBytes, plan.FreeBytes)
		case pool.pinned:
			plan.Refusal = fmt.Sprintf(
				"need %d bytes after planned evictions but every remaining run was loaded by hand; unload one or raise --max-index-disk",
				need)
		default:
			plan.Refusal = fmt.Sprintf(
				"need %d bytes but only %d available even after evicting every auto-loaded run; raise --max-index-disk",
				in.EstimateBytes, plan.FreeBytes)
		}

		return plan, &PlannerRefusedError{Plan: plan}
	}

	return plan, nil
}

// Retire returns the runs that are past their configuration's retention
// now that target, an auto-load, is in place.
func (p *Planner) Retire(target inventory.ID, all []inventory.Info) []inventory.ID {
	if p.tracker.Cap() == 0 {
		return nil
	}
	retire := pastRetention(all, target, p.policies.For(configOf(target)).Keep)
	ids := make([]inventory.ID, len(retire))
	for i := range retire {
		ids[i] = retire[i].ID
	}

	return ids
}

// planPool is what a load may evict, and why some runs are not in it.
type planPool struct {
	eligible []inventory.Info
	pinned   bool   // a pinned run, or one of unknown size, is held back
	claimed  bool   // another load in progress replaces a run
	kept     string // why the runs an auto-load may not evict are held back, or ""
}

func (p *Planner) candidates(in Input) planPool {
	var pool planPool
	newest := newestLoaded(in.All, in.Target)
	isNewest := in.Target.Split().Run > max(newest[configOf(in.Target)], newestInFlight(in))
	for i := range in.All {
		info := &in.All[i]
		if info.ID == in.Target {
			continue
		}
		cfg := configOf(info.ID)
		if info.State != inventory.StateLoaded {
			continue
		}
		if in.spokenFor(info.ID) {
			pool.claimed = true

			continue
		}
		if info.Pinned {
			pool.pinned = true

			continue
		}
		if info.IndexBytes == 0 {
			// Unknown size — refuse to evict blindly.
			pool.pinned = true

			continue
		}
		if in.Auto && !autoMayEvict(in.Target, info.ID, isNewest, newest) {
			// Held for being newest elsewhere, or for the target not being
			// its configuration's newest.
			if cfg == configOf(in.Target) || info.ID.Split().Run != newest[cfg] {
				pool.kept = KeptOwnReason
			} else if pool.kept == "" {
				pool.kept = KeptOtherReason
			}

			continue
		}
		pool.eligible = append(pool.eligible, *info)
	}

	return pool
}

// configOf is the configuration a run belongs to.
func configOf(id inventory.ID) string {
	p := id.Split()

	return p.Source + "/" + p.Inventory
}

// newestLoaded is the name of each configuration's newest loaded run
// besides target, which is loaded when its measured size is settled.
func newestLoaded(all []inventory.Info, target inventory.ID) map[string]string {
	newest := map[string]string{}
	for i := range all {
		if all[i].State != inventory.StateLoaded || all[i].ID == target {
			continue
		}
		cfg := configOf(all[i].ID)
		newest[cfg] = max(newest[cfg], all[i].ID.Split().Run)
	}

	return newest
}

// newestInFlight is the name of the newest run of the target's
// configuration that another load is building, or "".
func newestInFlight(in Input) string {
	var newest string
	for id := range in.InFlight {
		if id != in.Target && configOf(id) == configOf(in.Target) {
			newest = max(newest, id.Split().Run)
		}
	}

	return newest
}

// autoMayEvict: an auto-load takes an older run of its own configuration.
// It takes another configuration's run only for its own newest, and
// never that configuration's newest.
func autoMayEvict(target, victim inventory.ID, targetIsNewest bool, newest map[string]string) bool {
	victimRun := victim.Split().Run
	if configOf(target) == configOf(victim) {
		return victimRun < target.Split().Run
	}

	return targetIsNewest && victimRun < newest[configOf(victim)]
}

// pastRetention returns the loaded runs of target's configuration, oldest
// first, that must come out so it keeps `retention` runs with target.
// Runs newer than target count but never come out for it. Age is the
// run's timestamp, not when it was loaded. Pinned runs and runs of
// unknown size are neither counted nor returned.
func pastRetention(all []inventory.Info, target inventory.ID, retention uint32) []inventory.Info {
	var own []inventory.Info
	for i := range all {
		info := &all[i]
		if info.ID != target && info.State == inventory.StateLoaded && !info.Pinned && info.IndexBytes > 0 && configOf(info.ID) == configOf(target) {
			own = append(own, *info)
		}
	}
	excess := len(own) + 1 - int(retention)
	if excess <= 0 {
		return nil
	}
	// Run names are UTC timestamps (YYYY-MM-DDTHH-MM[-SS]Z), so byte
	// order is age order.
	slices.SortStableFunc(own, func(a, b inventory.Info) int {
		return strings.Compare(a.ID.Split().Run, b.ID.Split().Run)
	})
	own = own[:min(excess, len(own))]
	targetRun := target.Split().Run

	return slices.DeleteFunc(own, func(info inventory.Info) bool { return info.ID.Split().Run > targetRun })
}

// sortForEviction orders candidates for cross-config eviction: runs
// other loads retire first, then least recently used.
func sortForEviction(candidates []inventory.Info, retiring map[inventory.ID]bool) {
	slices.SortStableFunc(candidates, func(a, b inventory.Info) int {
		if ra, rb := retiring[a.ID], retiring[b.ID]; ra != rb {
			if ra {
				return -1
			}

			return 1
		}
		if a.LastAccessedAt.Equal(b.LastAccessedAt) {
			return a.LoadedAt.Compare(b.LoadedAt)
		}

		return a.LastAccessedAt.Compare(b.LastAccessedAt)
	})
}

func drop(pool []inventory.Info, id inventory.ID) []inventory.Info {
	out := pool[:0]
	for i := range pool {
		if pool[i].ID == id {
			continue
		}
		out = append(out, pool[i])
	}

	return out
}

// free is what a load could reserve once plan's runs are out.
func (p *Planner) free(plan Plan) uint64 {
	freed := plan.FreedBytes

	return p.tracker.Available() + freed - min(freed, p.tracker.Short())
}
