package handlers

import (
	"net/http"
	"time"

	"github.com/eunmann/s3-inv-db/internal/inventory"
)

// SummaryResponse is GET /api/summary: the dashboard's figures as raw
// numbers, built from the same DashboardData the page renders.
type SummaryResponse struct {
	Configurations []SummaryConfiguration `json:"configurations"`
	// Total sums each configuration's latest loaded run; null when none
	// is loaded.
	Total  *SummaryTotal `json:"total"`
	Status SummaryStatus `json:"status"`
}

// SummaryConfiguration is one inventory configuration: its latest
// loaded run and its newest run.
type SummaryConfiguration struct {
	SourceBucket string `json:"source_bucket"`
	Name         string `json:"inventory_name"`
	// Loaded is the newest loaded run; null when none is loaded.
	Loaded *SummaryLoadedRun `json:"loaded"`
	// Latest is the newest run; null before the first completed run.
	Latest *SummaryRun `json:"latest"`
}

// SummaryRun names a run and its state: loaded, building, failed or
// not_loaded.
type SummaryRun struct {
	ID    inventory.ID `json:"id"`
	Run   string       `json:"run"`
	State string       `json:"state"`
}

// SummaryLoadedRun is what a loaded run holds at its root.
type SummaryLoadedRun struct {
	ID          inventory.ID `json:"id"`
	Run         string       `json:"run"`
	ObjectCount uint64       `json:"object_count"`
	TotalBytes  uint64       `json:"total_bytes"`
	// MonthlyCostMicrodollars is null without storage-class data.
	MonthlyCostMicrodollars *uint64 `json:"monthly_cost_microdollars"`
	// Change is null when the configuration has no earlier loaded run.
	Change *SummaryChange `json:"change"`
}

// SummaryChange is a loaded run's change since the configuration's
// loaded run before it.
type SummaryChange struct {
	SinceID      inventory.ID `json:"since_id"`
	SinceRun     string       `json:"since_run"`
	ObjectsDelta int64        `json:"objects_delta"`
	BytesDelta   int64        `json:"bytes_delta"`
	// CostDeltaMicrodollars is null unless both runs are priced.
	CostDeltaMicrodollars *int64 `json:"cost_delta_microdollars"`
}

// SummaryTotal sums each configuration's latest loaded run.
type SummaryTotal struct {
	Configurations int    `json:"configurations"`
	Buckets        int    `json:"buckets"`
	ObjectCount    uint64 `json:"object_count"`
	TotalBytes     uint64 `json:"total_bytes"`
	// MonthlyCostMicrodollars is null unless every summed run is priced.
	MonthlyCostMicrodollars *uint64 `json:"monthly_cost_microdollars"`
}

// SummaryStatus is the dashboard's system status.
type SummaryStatus struct {
	RunsDiscovered   int `json:"runs_discovered"`
	RunsLoaded       int `json:"runs_loaded"`
	BuildsInProgress int `json:"builds_in_progress"`
	FailedBuilds     int `json:"failed_builds"`
	// FailedRuns names the first failed builds; FailedBuilds counts
	// them all.
	FailedRuns []SummaryFailedRun `json:"failed_runs"`
	AutoLoad   SummaryAutoLoad    `json:"auto_load"`
	Disk       DiskBudgetResponse `json:"disk"`
	Discovery  SummaryDiscovery   `json:"discovery"`
}

// SummaryFailedRun is a run whose last build failed, and why in a
// sentence.
type SummaryFailedRun struct {
	ID    inventory.ID `json:"id"`
	Run   string       `json:"run"`
	Error string       `json:"error"`
}

// SummaryAutoLoad is the auto-loader's state: whether the server runs
// it, the configurations opted in, and their poll or load failures.
type SummaryAutoLoad struct {
	Running        bool `json:"running"`
	Configurations int  `json:"configurations"`
	Issues         int  `json:"issues"`
}

// SummaryDiscovery is the state of listing the inventory source.
type SummaryDiscovery struct {
	Enabled  bool   `json:"enabled"`
	Source   string `json:"source,omitempty"`
	ListedAt string `json:"listed_at,omitempty"` // RFC 3339
	Error    string `json:"error,omitempty"`
}

// SummaryAPI returns the dashboard's data as JSON.
func (h *Handlers) SummaryAPI(w http.ResponseWriter, r *http.Request) {
	WriteJSON(w, http.StatusOK, newSummary(h.dashboard(r.Context())))
}

func newSummary(d DashboardData) SummaryResponse {
	s := SummaryResponse{
		Configurations: make([]SummaryConfiguration, 0, len(d.Configs)),
		Status: SummaryStatus{
			RunsDiscovered:   d.TotalRuns,
			RunsLoaded:       d.LoadedRuns,
			BuildsInProgress: d.BuildingRuns,
			FailedBuilds:     d.FailedCount,
			FailedRuns:       make([]SummaryFailedRun, 0, len(d.FailedRuns)),
			AutoLoad:         SummaryAutoLoad{Running: d.AutoLoadRunning, Configurations: d.AutoLoadConfigs, Issues: d.AutoLoadIssues},
			Disk:             d.Disk.Budget,
			Discovery:        SummaryDiscovery{Enabled: d.HasDiscovery, Source: d.S3Source, Error: d.DiscoveryError},
		},
	}
	if !d.ListedAt.IsZero() {
		s.Status.Discovery.ListedAt = d.ListedAt.UTC().Format(time.RFC3339)
	}
	if t := d.Total; t != nil {
		s.Total = &SummaryTotal{Configurations: t.Configs, Buckets: t.Buckets, ObjectCount: t.Objects, TotalBytes: t.Bytes}
		if t.CostH != "" {
			s.Total.MonthlyCostMicrodollars = &t.CostMicro
		}
	}
	for i := range d.Configs {
		s.Configurations = append(s.Configurations, summaryConfiguration(&d.Configs[i]))
	}
	for i := range d.FailedRuns {
		f := &d.FailedRuns[i]
		s.Status.FailedRuns = append(s.Status.FailedRuns, SummaryFailedRun{ID: f.CompositeID(), Run: f.Run, Error: f.ErrorSummary()})
	}

	return s
}

func summaryConfiguration(c *DashboardConfig) SummaryConfiguration {
	out := SummaryConfiguration{SourceBucket: c.SourceBucket, Name: c.Name}
	if c.Latest.Run != "" {
		out.Latest = &SummaryRun{ID: c.Latest.CompositeID(), Run: c.Latest.Run, State: runStateName(&c.Latest)}
	}
	l := c.Loaded
	if l == nil {
		return out
	}
	out.Loaded = &SummaryLoadedRun{ID: l.CompositeID(), Run: l.Run, ObjectCount: l.Stats.Objects, TotalBytes: l.Stats.Bytes}
	if l.Stats.CostH != "" {
		out.Loaded.MonthlyCostMicrodollars = &l.Stats.CostMicro
	}
	if d := c.Delta; d != nil {
		ch := &SummaryChange{SinceID: d.Since, SinceRun: d.Since.Split().Run, ObjectsDelta: d.Objects, BytesDelta: d.Bytes}
		if d.Priced {
			ch.CostDeltaMicrodollars = &d.CostMicro
		}
		out.Loaded.Change = ch
	}

	return out
}

// runStateName is the state the dashboard counts a run under, in the
// order tallyRuns checks.
func runStateName(v *DiscoveredRowView) string {
	switch {
	case v.State.IsLoaded():
		return string(inventory.StateLoaded)
	case v.Busy():
		return "building"
	case v.Failed():
		return "failed"
	default:
		return string(inventory.StateNotLoaded)
	}
}
