package budget_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/budget"
	"github.com/eunmann/s3-inv-db/internal/inventory"
)

// keep is the policies of configurations that keep that many runs.
func keep(runs map[string]uint32) inventory.Policies {
	p := inventory.Policies{ByConfig: map[string]inventory.Policy{}}
	for config, n := range runs {
		p.ByConfig[config] = inventory.Policy{AutoLoad: true, Keep: n}
	}

	return p
}

func loaded(id string, bytes uint64, loadedAt, accessedAt time.Time, pinned bool) inventory.Info {
	return inventory.Info{
		ID:             inventory.ID(id),
		State:          inventory.StateLoaded,
		IndexBytes:     bytes,
		LoadedAt:       loadedAt,
		LastAccessedAt: accessedAt,
		Pinned:         pinned,
	}
}

func TestPlanner_FitsWithoutEviction(t *testing.T) {
	tr := budget.New(1000, 0, fixedUsed(100))
	p := budget.NewPlanner(tr, inventory.Policies{})
	in := budget.Input{
		Target:        "src/inv/runC",
		EstimateBytes: 200,
		All:           []inventory.Info{loaded("src/inv/runA", 100, time.Unix(1, 0), time.Unix(1, 0), false)},
	}
	plan, err := p.Plan(in)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if !plan.Fits() {
		t.Errorf("expected fit, got refusal: %s", plan.Refusal)
	}
	if len(plan.Evict) != 0 {
		t.Errorf("expected no evictions, got %v", plan.Evict)
	}
}

func TestPlanner_EvictsWithinConfigToRespectRetention(t *testing.T) {
	tr := budget.New(1000, 0, fixedUsed(200))
	cfg := keep(map[string]uint32{"src/inv": 2})
	p := budget.NewPlanner(tr, cfg)
	in := budget.Input{
		Target:        "src/inv/runC",
		EstimateBytes: 100,
		All: []inventory.Info{
			loaded("src/inv/runA", 100, time.Unix(1, 0), time.Unix(1, 0), false),
			loaded("src/inv/runB", 100, time.Unix(2, 0), time.Unix(2, 0), false),
		},
	}
	plan, err := p.Plan(in)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if !plan.Fits() {
		t.Fatalf("expected fit, got %s", plan.Refusal)
	}
	// The load fits, so the run past retention waits for it to succeed.
	if len(plan.Evict) != 0 || len(plan.AfterLoad) != 1 || plan.AfterLoad[0] != "src/inv/runA" {
		t.Errorf("Evict = %v, AfterLoad = %v; want runA after the load", plan.Evict, plan.AfterLoad)
	}
}

func TestPlanner_GlobalLRUWhenStillOverBudget(t *testing.T) {
	tr := budget.New(1000, 0, fixedUsed(800))
	cfg := keep(map[string]uint32{"alpha/inv": 5, "beta/inv": 5}) // retention won't force eviction
	p := budget.NewPlanner(tr, cfg)
	in := budget.Input{
		Target:        "gamma/inv/run1",
		EstimateBytes: 400,
		All: []inventory.Info{
			loaded("alpha/inv/run1", 400, time.Unix(1, 0), time.Unix(10, 0), false),
			loaded("beta/inv/run1", 400, time.Unix(2, 0), time.Unix(5, 0), false),
		},
	}
	plan, err := p.Plan(in)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if !plan.Fits() {
		t.Fatalf("expected fit, got %s", plan.Refusal)
	}
	// beta has older LastAccessedAt -> evicted first.
	if len(plan.Evict) != 1 || plan.Evict[0] != "beta/inv/run1" {
		t.Errorf("expected to evict beta first (oldest accessed), got %v", plan.Evict)
	}
}

func TestPlanner_RefusesWhenAllPinned(t *testing.T) {
	tr := budget.New(500, 0, fixedUsed(400))
	p := budget.NewPlanner(tr, inventory.Policies{})
	in := budget.Input{
		Target:        "src/inv/runNew",
		EstimateBytes: 200,
		All:           []inventory.Info{loaded("src/inv/runOld", 400, time.Unix(1, 0), time.Unix(1, 0), true)},
	}
	plan, err := p.Plan(in)
	var refused *budget.PlannerRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("expected PlannerRefusedError, got %v", err)
	}
	if plan.Fits() {
		t.Errorf("expected refusal, got fit with evictions %v", plan.Evict)
	}
	if refused.Plan.Refusal == "" {
		t.Error("refused error must carry plan with non-empty Refusal")
	}
}

func TestPlanner_RefusesWhenEstimateExceedsCap(t *testing.T) {
	tr := budget.New(500, 0, fixedUsed(0))
	p := budget.NewPlanner(tr, inventory.Policies{})
	in := budget.Input{
		Target:        "src/inv/run1",
		EstimateBytes: 600,
	}
	plan, err := p.Plan(in)
	if _, ok := errors.AsType[*budget.PlannerRefusedError](err); !ok {
		t.Fatalf("expected PlannerRefusedError, got %v", err)
	}
	if plan.Fits() {
		t.Error("estimate over cap must refuse")
	}
}

func TestPlanner_ZeroCapPassesThrough(t *testing.T) {
	// No --max-index-disk configured — the planner must not police
	// anything. Otherwise manual loads break for every deployment that
	// hasn't opted into the budget (the regression that prompted this
	// test).
	tr := budget.New(0, 0, fixedUsed(0))
	p := budget.NewPlanner(tr, inventory.Policies{})
	plan, _ := p.Plan(budget.Input{Target: "a/b/c", EstimateBytes: 1})
	if !plan.Fits() {
		t.Errorf("zero-cap planner should pass through, got refusal: %s", plan.Refusal)
	}
}

func TestPlanner_SkipsRunsWithoutKnownSize(t *testing.T) {
	tr := budget.New(1000, 0, fixedUsed(400)) // accounted for elsewhere
	p := budget.NewPlanner(tr, inventory.Policies{})
	in := budget.Input{
		Target:        "src/inv/run2",
		EstimateBytes: 700,
		All: []inventory.Info{
			loaded("src/inv/run1", 0, time.Unix(1, 0), time.Unix(1, 0), false), // unknown bytes, skip
		},
	}
	plan, err := p.Plan(in)
	if _, ok := errors.AsType[*budget.PlannerRefusedError](err); !ok {
		t.Fatalf("expected PlannerRefusedError, got %v", err)
	}
	if plan.Fits() {
		t.Error("unknown-size eligible run should not be evicted blindly; expected refusal")
	}
}

// Retention keeps the newest runs. Evicting by load time removed a newer
// run that happened to load first, and the auto-loader then reloaded it
// on its next tick — an evict/rebuild loop.
func TestPlanner_RetentionEvictsOldestRunNotOldestLoad(t *testing.T) {
	tr := budget.New(1000, 0, fixedUsed(200))
	p := budget.NewPlanner(tr, keep(map[string]uint32{"src/inv": 2}))
	in := budget.Input{
		Target:        "src/inv/2026-01-03T00-00Z",
		EstimateBytes: 100,
		All: []inventory.Info{
			loaded("src/inv/2026-01-01T00-00Z", 100, time.Unix(5, 0), time.Unix(5, 0), false),
			loaded("src/inv/2026-01-02T00-00Z", 100, time.Unix(1, 0), time.Unix(1, 0), false),
		},
	}
	plan, err := p.Plan(in)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(plan.AfterLoad) != 1 || plan.AfterLoad[0] != "src/inv/2026-01-01T00-00Z" {
		t.Errorf("AfterLoad = %v, want the oldest run 2026-01-01", plan.AfterLoad)
	}
}

// A run past retention is the first to go when the load needs disk now:
// it leaves anyway, so no other configuration's run is evicted for it.
func TestPlanner_RetentionVictimCoversDiskNeedFirst(t *testing.T) {
	tr := budget.New(1000, 0, fixedUsed(950))
	p := budget.NewPlanner(tr, keep(map[string]uint32{"src/inv": 2}))
	in := budget.Input{
		Target:        "src/inv/2026-01-03T00-00Z",
		EstimateBytes: 100,
		All: []inventory.Info{
			loaded("other/inv/2026-01-01T00-00Z", 750, time.Unix(1, 0), time.Unix(1, 0), false),
			loaded("src/inv/2026-01-01T00-00Z", 100, time.Unix(5, 0), time.Unix(5, 0), false),
			loaded("src/inv/2026-01-02T00-00Z", 100, time.Unix(6, 0), time.Unix(6, 0), false),
		},
	}
	plan, err := p.Plan(in)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(plan.Evict) != 1 || plan.Evict[0] != "src/inv/2026-01-01T00-00Z" || len(plan.AfterLoad) != 0 {
		t.Errorf("Evict = %v, AfterLoad = %v; want the run past retention evicted before the build", plan.Evict, plan.AfterLoad)
	}
}

// A pinned (manual) load evicts for disk only: pinned runs don't count
// toward retention, so retiring an auto-loaded run would only make the
// auto-loader rebuild it.
func TestPlanner_PinnedLoadDoesNotRetire(t *testing.T) {
	tr := budget.New(1000, 0, fixedUsed(200))
	p := budget.NewPlanner(tr, keep(map[string]uint32{"src/inv": 2}))
	in := budget.Input{
		Target:        "src/inv/2025-12-31T00-00Z",
		EstimateBytes: 100,
		Pinned:        true,
		All: []inventory.Info{
			loaded("src/inv/2026-01-01T00-00Z", 100, time.Unix(5, 0), time.Unix(5, 0), false),
			loaded("src/inv/2026-01-02T00-00Z", 100, time.Unix(6, 0), time.Unix(6, 0), false),
		},
	}
	plan, err := p.Plan(in)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(plan.Evict) != 0 || len(plan.AfterLoad) != 0 {
		t.Errorf("Evict = %v, AfterLoad = %v; want nothing for a pinned load that fits", plan.Evict, plan.AfterLoad)
	}
}

// A run another in-flight load retires once it finishes is the first to
// go for disk: it leaves anyway, so no run worth keeping is evicted in
// its place.
func TestPlanner_RetiringRunsGoBeforeLRU(t *testing.T) {
	tr := budget.New(1000, 0, fixedUsed(1000))
	p := budget.NewPlanner(tr, inventory.Policies{})
	in := budget.Input{
		Target:        "y/inv/2026-01-01T00-00Z",
		EstimateBytes: 100,
		All: []inventory.Info{
			loaded("z/inv/2026-01-01T00-00Z", 100, time.Unix(1, 0), time.Unix(1, 0), false),
			loaded("x/inv/2026-01-01T00-00Z", 100, time.Unix(5, 0), time.Unix(5, 0), false),
			loaded("x/inv/2026-01-02T00-00Z", 100, time.Unix(6, 0), time.Unix(6, 0), false),
		},
		Retiring: map[inventory.ID]bool{"x/inv/2026-01-01T00-00Z": true},
	}
	plan, err := p.Plan(in)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if len(plan.Evict) != 1 || plan.Evict[0] != "x/inv/2026-01-01T00-00Z" {
		t.Errorf("Evict = %v, want the run another load retires", plan.Evict)
	}
}

// An auto-load evicts only what the auto-loader would not load again; a
// manual load evicts by least recent use.
func TestPlanner_AutoLoadKeepsOthersNewest(t *testing.T) {
	now := time.Now()
	run := func(id string) inventory.Info { return loaded(id, 100, now, now, false) }
	tests := []struct {
		name   string
		target inventory.ID
		all    []inventory.Info
		manual bool
		evict  inventory.ID // "" for a refusal
		reason string
	}{
		{"other's newest", "b/i/2026-01-05T00-00Z", []inventory.Info{run("a/i/2026-01-01T00-00Z")}, false, "", budget.KeptOtherReason},
		{"other's newest, by hand", "b/i/2026-01-05T00-00Z", []inventory.Info{run("a/i/2026-01-01T00-00Z")}, true, "a/i/2026-01-01T00-00Z", ""},
		{"other's older", "b/i/2026-01-05T00-00Z", []inventory.Info{run("a/i/2026-01-02T00-00Z"), run("a/i/2026-01-01T00-00Z")}, false, "a/i/2026-01-01T00-00Z", ""},
		{"other's older, for a second run", "b/i/2026-01-04T00-00Z", []inventory.Info{run("a/i/2026-01-02T00-00Z"), run("a/i/2026-01-01T00-00Z"), run("b/i/2026-01-05T00-00Z")}, false, "", budget.KeptOwnReason},
		{"other's newest, behind its own pinned", "b/i/2026-01-04T00-00Z", []inventory.Info{loaded("b/i/2026-01-05T00-00Z", 100, now, now, true), run("a/i/2026-01-01T00-00Z")}, false, "", budget.KeptOtherReason},
		{"other's older, behind its own pinned", "b/i/2026-01-04T00-00Z", []inventory.Info{loaded("b/i/2026-01-05T00-00Z", 100, now, now, true), run("a/i/2026-01-01T00-00Z"), run("a/i/2026-01-02T00-00Z")}, false, "", budget.KeptOwnReason},
		{"own newer", "b/i/2026-01-04T00-00Z", []inventory.Info{run("b/i/2026-01-05T00-00Z")}, false, "", budget.KeptOwnReason},
		{"own older", "b/i/2026-01-05T00-00Z", []inventory.Info{run("b/i/2026-01-04T00-00Z"), run("a/i/2026-01-01T00-00Z")}, false, "b/i/2026-01-04T00-00Z", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			size := uint64(100 * len(tt.all))
			tr := budget.New(size, 0, fixedUsed(size))
			plan, err := budget.NewPlanner(tr, inventory.Policies{}).Plan(budget.Input{Target: tt.target, All: tt.all, EstimateBytes: 100, Auto: !tt.manual, Pinned: tt.manual})
			if tt.evict == "" {
				if _, refused := errors.AsType[*budget.PlannerRefusedError](err); !refused || !strings.Contains(plan.Refusal, tt.reason) {
					t.Errorf("err = %v, refusal %q; want a refusal saying why", err, plan.Refusal)
				}

				return
			}
			if err != nil || len(plan.Evict) != 1 || plan.Evict[0] != tt.evict {
				t.Errorf("evicts %v (%v), want %s", plan.Evict, err, tt.evict)
			}
		})
	}
}

// A run another load replaces frees nothing for this one, and the refusal
// says to wait rather than that every run was loaded by hand.
func TestPlanner_ClaimedRunRefusalSaysToWait(t *testing.T) {
	now := time.Now()
	const claimed inventory.ID = "a/i/2026-01-01T00-00Z"
	plan, err := budget.NewPlanner(budget.New(100, 0, fixedUsed(100)), inventory.Policies{}).Plan(budget.Input{
		Target:        "b/i/2026-01-01T00-00Z",
		All:           []inventory.Info{loaded(string(claimed), 100, now, now, false)},
		EstimateBytes: 100,
		Pinned:        true,
		Claimed:       map[inventory.ID]bool{claimed: true},
	})
	if _, refused := errors.AsType[*budget.PlannerRefusedError](err); !refused || !strings.Contains(plan.Refusal, "try again once it ends") {
		t.Errorf("err = %v, refusal %q; want one that says to wait", err, plan.Refusal)
	}
}

// A refusal while settling says how much of the need could be freed.
func TestPlanner_SettlingRefusalSaysWhatCouldBeFreed(t *testing.T) {
	now := time.Now()
	tr := budget.New(1000, 0, fixedUsed(1050))
	plan, err := budget.NewPlanner(tr, inventory.Policies{}).Plan(budget.Input{
		Target: "b/i/2026-01-01T00-00Z", EstimateBytes: 50, Pinned: true, Settling: true,
		All: []inventory.Info{loaded("a/i/2026-01-01T00-00Z", 45, now, now, false)},
	})
	if err == nil || !strings.Contains(plan.Refusal, "need 50 bytes but only 45 available") {
		t.Errorf("refusal = %q (%v), want 45 of 50", plan.Refusal, err)
	}
}
