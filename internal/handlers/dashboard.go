package handlers

import (
	"context"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/rs/zerolog"
)

// dashboardFailedShown caps the failed builds the dashboard names; the
// rest are a link away on the inventories page.
const dashboardFailedShown = 5

// DashboardData contains data for the dashboard page: what each
// inventory configuration holds first, the system's state after.
type DashboardData struct {
	// Total sums each bucket's latest loaded run; nil when none is loaded.
	Total         *DashboardTotal
	Disk          DashboardDisk
	Title         string
	Notice        *ListingNotice
	SnapshotAge   string
	NextRefreshIn string
	S3Source      string
	Configs       []DashboardConfig
	// FailedRuns are the first runs whose last build failed;
	// FailedCount counts them all.
	FailedRuns      []DiscoveredRowView
	FailedCount     int
	TotalRuns       int
	LoadedRuns      int
	BuildingRuns    int
	AutoLoadConfigs int
	AutoLoadIssues  int
	AutoLoadRunning bool
	HasDiscovery    bool
}

// MoreFailed counts the failed builds not named on the dashboard.
func (d DashboardData) MoreFailed() int { return d.FailedCount - len(d.FailedRuns) }

// DashboardConfig is one inventory configuration on the dashboard: its
// newest loaded run's totals, the change since the loaded run before
// it, and its newest run when that isn't the loaded one.
type DashboardConfig struct {
	// Loaded is the newest loaded run, with Stats; nil when none is.
	Loaded *DiscoveredRowView
	// Delta compares Loaded with the loaded run before it.
	Delta *RunDelta
	// Latest is the newest run; the same run as Loaded when that is
	// loaded.
	Latest       DiscoveredRowView
	SourceBucket string
	Name         string
	// ListError is why S3 couldn't list the configuration's runs.
	ListError   string
	LoadedDateH string
	LatestDateH string
}

// DomID is the configuration's id made safe for HTML ids.
func (c DashboardConfig) DomID() string { return domID(c.SourceBucket + "/" + c.Name) }

// NewerRun: a run newer than the loaded one exists.
func (c DashboardConfig) NewerRun() bool {
	return c.Loaded != nil && c.Latest.Run != "" && c.Latest.Run != c.Loaded.Run
}

// DashboardTotal is the sum of each bucket's latest loaded run.
type DashboardTotal struct {
	Stats   RunStats
	Buckets int
}

// Label names what the total covers.
func (t DashboardTotal) Label() string {
	return "Latest loaded runs of " + templates.Plural(t.Buckets, "bucket", "buckets")
}

// DashboardDisk is the disk the loaded indexes use, against the
// max_index_disk budget when one is set: a short figure and bar, the
// detail in Detail.
type DashboardDisk struct {
	Used templates.Quantity
	// Cap is nil when no budget is set.
	Cap *templates.Quantity
	// Reserved is nil when no build holds a reservation.
	Reserved *templates.Quantity
	// PctH is the share of the budget on disk ("12%", "<1%").
	PctH   string
	Detail string
	// UsedPct and ReservedPct size the bar's two segments; together at
	// most 100. Pct is their sum and colours the bar.
	UsedPct     int
	ReservedPct int
	Pct         int
}

// Dashboard renders the dashboard HTML page.
func (h *Handlers) Dashboard(w http.ResponseWriter, r *http.Request) {
	data := DashboardData{
		Title:           "Dashboard",
		S3Source:        h.s3SourceURI,
		HasDiscovery:    h.discovery.Enabled(),
		AutoLoadRunning: h.autoLoadRunning,
	}
	h.fillDisk(&data)
	if !data.HasDiscovery {
		h.renderHTML(w, r, "dashboard.html", "failed to render dashboard", data)

		return
	}

	ctx := r.Context()
	views, listing, err := h.discovery.Snapshot(ctx)
	if err != nil {
		zerolog.Ctx(ctx).Error().Err(err).Msg("dashboard discovery failed")
		listing.Err, listing.FailedAt = err, time.Now()
	}
	if !listing.At.IsZero() {
		data.SnapshotAge = templates.Span(time.Since(listing.At))
		if h.discoveryRefreshInterval > 0 {
			remaining := time.Until(listing.At.Add(h.discoveryRefreshInterval))
			if remaining <= 0 {
				data.NextRefreshIn = "due now"
			} else {
				data.NextRefreshIn = templates.Span(remaining.Round(time.Second))
			}
		}
	}

	now := time.Now()
	configs, failed := h.groupRuns(ctx, views)
	data.Notice = listingNotice(listing, failed)
	for _, c := range configs {
		tallyRuns(&data, c.Runs)
		data.Configs = append(data.Configs, h.dashboardConfig(ctx, c, now))
	}
	slices.SortFunc(data.Configs, func(a, b DashboardConfig) int {
		if c := strings.Compare(a.SourceBucket, b.SourceBucket); c != 0 {
			return c
		}

		return strings.Compare(a.Name, b.Name)
	})
	data.Total = sumLatestLoaded(data.Configs)
	h.fillAutoLoad(ctx, &data)

	h.renderHTML(w, r, "dashboard.html", "failed to render dashboard", data)
}

// tallyRuns counts one configuration's runs into the system status.
func tallyRuns(data *DashboardData, runs []DiscoveredRowView) {
	for i := range runs {
		r := &runs[i]
		if !r.Gone {
			data.TotalRuns++
		}
		switch {
		case r.State.IsLoaded():
			data.LoadedRuns++
		case r.Busy():
			data.BuildingRuns++
		case r.Failed():
			data.FailedCount++
			if len(data.FailedRuns) < dashboardFailedShown {
				data.FailedRuns = append(data.FailedRuns, *r)
			}
		}
	}
}

// dashboardConfig summarizes one configuration's runs (newest first,
// linked): only its newest loaded run and the one before it are read.
func (h *Handlers) dashboardConfig(ctx context.Context, cfg configRuns, now time.Time) DashboardConfig {
	runs := cfg.Runs
	c := DashboardConfig{SourceBucket: cfg.SourceBucket, Name: cfg.Name, ListError: cfg.ListError}
	if len(runs) == 0 {
		return c
	}
	c.Latest = runs[0]
	c.LatestDateH = runDateLabel(c.Latest.Run, now)
	for i := range runs {
		if !runs[i].State.IsLoaded() {
			continue
		}
		loaded := runs[i]
		h.addStats(ctx, &loaded)
		if loaded.Stats == nil {
			continue
		}
		c.Loaded = &loaded
		c.LoadedDateH = runDateLabel(loaded.Run, now)
		c.Delta = h.deltaFromPrevious(ctx, runs[i+1:], &loaded, now)

		break
	}

	return c
}

// deltaFromPrevious compares loaded with the loaded run before it among
// older, its configuration's older runs.
func (h *Handlers) deltaFromPrevious(ctx context.Context, older []DiscoveredRowView, loaded *DiscoveredRowView, now time.Time) *RunDelta {
	if loaded.PrevLoaded == "" {
		return nil
	}
	for i := range older {
		if older[i].CompositeID() != loaded.PrevLoaded {
			continue
		}
		prev := older[i]
		h.addStats(ctx, &prev)
		if prev.Stats == nil {
			return nil
		}
		d := newRunDelta(*prev.Stats, *loaded.Stats, prev.Run, now)

		return &d
	}

	return nil
}

// sumLatestLoaded totals the loaded data once: each configuration's
// newest loaded run, and of a bucket with several configurations, whose
// inventories may list the same objects, the one with the most objects.
func sumLatestLoaded(configs []DashboardConfig) *DashboardTotal {
	largest := map[string]*RunStats{}
	for i := range configs {
		l := configs[i].Loaded
		if l == nil {
			continue
		}
		if cur, ok := largest[configs[i].SourceBucket]; !ok || l.Stats.Objects > cur.Objects {
			largest[configs[i].SourceBucket] = l.Stats
		}
	}
	if len(largest) == 0 {
		return nil
	}
	t := &DashboardTotal{Buckets: len(largest), Stats: RunStats{HasTiers: true, Priced: true}}
	for _, st := range largest {
		t.Stats.Objects += st.Objects
		t.Stats.Bytes += st.Bytes
		t.Stats.CostMicro += st.CostMicro
		t.Stats.Priced = t.Stats.Priced && (st.Priced || st.Objects == 0)
	}

	return t
}

func (h *Handlers) fillDisk(data *DashboardData) {
	used, capBytes := h.tracker.Used(), h.tracker.Cap()
	data.Disk = DashboardDisk{Used: templates.Bytes(used)}
	d := &data.Disk
	if capBytes == 0 {
		d.Detail = "Loaded indexes on disk. No max_index_disk is set, so runs are never unloaded to free space."

		return
	}
	reserved := h.tracker.Reserved()
	limit := templates.Bytes(capBytes)
	d.Cap = &limit
	if reserved > 0 {
		q := templates.Bytes(reserved)
		d.Reserved = &q
	}
	d.UsedPct = min(100, int(float64(used)/float64(capBytes)*100))
	d.ReservedPct = min(100-d.UsedPct, int(float64(reserved)/float64(capBytes)*100))
	d.Pct = d.UsedPct + d.ReservedPct
	d.PctH = strconv.Itoa(d.UsedPct) + "%"
	if d.UsedPct == 0 && used > 0 {
		d.PctH = "<1%"
	}
	d.Detail = humanfmt.BytesUint64(h.tracker.Available()) + " available, " + humanfmt.BytesUint64(h.tracker.Headroom()) + " kept free"
}

func (h *Handlers) fillAutoLoad(ctx context.Context, data *DashboardData) {
	configs := h.autoLoadConfigs(ctx)
	data.AutoLoadConfigs = len(configs)
	for _, c := range configs {
		if c.LastPollError != "" {
			data.AutoLoadIssues++
		}
	}
	infos := h.manager.List()
	for i := range infos {
		if _, on := configs[infos[i].ID.ConfigID()]; on && infos[i].AutoLoadFailureCount > 0 {
			data.AutoLoadIssues++
		}
	}
}
