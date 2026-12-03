package handlers_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/PuerkitoBio/goquery"
	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/google/go-cmp/cmp"
)

// getSummary returns GET /api/summary's body.
func getSummary(t *testing.T, h *handlers.Handlers) string {
	t.Helper()
	w := httptest.NewRecorder()
	h.SummaryAPI(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/summary", http.NoBody))
	if w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("status %d, Content-Type %q: %s", w.Code, w.Header().Get("Content-Type"), w.Body.String())
	}

	return w.Body.String()
}

func decodeSummary(t *testing.T, body string) handlers.SummaryResponse {
	t.Helper()
	var s handlers.SummaryResponse
	if err := json.Unmarshal([]byte(body), &s); err != nil {
		t.Fatalf("decode: %v", err)
	}

	return s
}

// TestSummaryAPI_MatchesDashboard: the summary holds the dashboard's
// figures as numbers, configuration by configuration: a loaded run with
// a previous loaded run and its change, one without (change null), one
// with nothing loaded; then the total and the system status.
func TestSummaryAPI_MatchesDashboard(t *testing.T) {
	h := newOverviewHandlers(t,
		extraRun{inv: logsRun, objs: []costObj{{"z/q", 5 * gib, tiers.Standard}}},
		extraRun{inv: unusedRun})
	s := decodeSummary(t, getSummary(t, h))
	doc := renderDashboard(t, h)

	articles := doc.Find("article")
	if articles.Length() != len(s.Configurations) {
		t.Fatalf("%d configurations, dashboard shows %d", len(s.Configurations), articles.Length())
	}
	articles.Each(func(i int, a *goquery.Selection) {
		c := s.Configurations[i]
		if got, want := squash(a.Find("h2").Text()), c.SourceBucket+" "+c.Name; got != want {
			t.Errorf("configuration %d is %q on the dashboard, %q in the summary", i, got, want)
		}
		if c.Loaded == nil {
			if a.Find("dl").Length() != 0 {
				t.Errorf("%s: dashboard shows figures, summary has no loaded run", c.Name)
			}

			return
		}
		figures := strings.Join(a.Find("dd").Map(func(_ int, dd *goquery.Selection) string { return squash(dd.Text()) }), " | ")
		want := humanfmt.CountUint64(c.Loaded.ObjectCount) + " | " + humanfmt.BytesUint64(c.Loaded.TotalBytes) + " | " + pricing.FormatCost(*c.Loaded.MonthlyCostMicrodollars) + "/mo"
		if figures != want {
			t.Errorf("%s: dashboard shows %q, summary %q", c.Name, figures, want)
		}
	})

	if len(s.Configurations) != 3 {
		t.Fatalf("configurations %+v, want logs/daily, new/weekly, src/inv", s.Configurations)
	}
	src := s.Configurations[2]
	wantSrc := handlers.SummaryConfiguration{
		SourceBucket: "src", Name: "inv",
		Latest: &handlers.SummaryRun{ID: runID(overviewRuns[0]), Run: overviewRuns[0], State: "not_loaded"},
		Loaded: &handlers.SummaryLoadedRun{
			ID: runID(overviewRuns[1]), Run: overviewRuns[1], ObjectCount: 2, TotalBytes: 3 * gib,
			MonthlyCostMicrodollars: src.Loaded.MonthlyCostMicrodollars,
			Change: &handlers.SummaryChange{
				SinceID: runID(overviewRuns[4]), SinceRun: overviewRuns[4], ObjectsDelta: 1, BytesDelta: 2 * gib,
				CostDeltaMicrodollars: src.Loaded.Change.CostDeltaMicrodollars,
			},
		},
	}
	if diff := cmp.Diff(wantSrc, src); diff != "" {
		t.Errorf("src/inv (-want +got):\n%s", diff)
	}
	if c := src.Loaded.Change.CostDeltaMicrodollars; c == nil || *c <= 0 {
		t.Errorf("cost change %v, want the growth of 2 GiB of Standard", c)
	}
	if line := squash(doc.Find(`article:contains("src") p:contains("since")`).Text()); !strings.Contains(line, "+"+humanfmt.BytesUint64(2*gib)+" · +1 object") {
		t.Errorf("dashboard change line %q", line)
	}

	logs := s.Configurations[0]
	if logs.Loaded == nil || logs.Loaded.Change != nil || logs.Latest == nil || logs.Latest.State != "loaded" || logs.Latest.ID != logs.Loaded.ID {
		t.Errorf("logs/daily, loaded with no earlier run: %+v", logs)
	}
	unused := s.Configurations[1]
	if unused.Loaded != nil || unused.Latest == nil || unused.Latest.State != "not_loaded" {
		t.Errorf("new/weekly, nothing loaded: %+v", unused)
	}

	if s.Total == nil || s.Total.Configurations != 2 || s.Total.Buckets != 2 || s.Total.ObjectCount != 3 || s.Total.TotalBytes != 8*gib || s.Total.MonthlyCostMicrodollars == nil {
		t.Errorf("total %+v", s.Total)
	}
	total := squash(doc.Find(`p:contains("Latest loaded runs of")`).Text())
	if want := humanfmt.CountUint64(s.Total.ObjectCount) + " objects · " + humanfmt.BytesUint64(s.Total.TotalBytes) + " · est. " + pricing.FormatCost(*s.Total.MonthlyCostMicrodollars) + "/mo"; !strings.HasSuffix(total, want) {
		t.Errorf("dashboard total %q, summary %q", total, want)
	}

	st := s.Status
	if st.RunsDiscovered != 8 || st.RunsLoaded != 3 || st.BuildsInProgress != 0 || st.FailedBuilds != 1 || st.AutoLoad.Running {
		t.Errorf("status %+v", st)
	}
	if len(st.FailedRuns) != 1 || st.FailedRuns[0].ID != runID(overviewRuns[3]) || !strings.HasPrefix(st.FailedRuns[0].Error, "An inventory data file is missing from S3") {
		t.Errorf("failed runs %+v", st.FailedRuns)
	}
	if !st.Discovery.Enabled || st.Discovery.ListedAt == "" || st.Discovery.Error != "" {
		t.Errorf("discovery %+v", st.Discovery)
	}
	if st.Disk.UsedBytes == 0 || st.Disk.CapBytes != 0 {
		t.Errorf("disk %+v, want the loaded indexes' bytes and no budget", st.Disk)
	}
	if got := squash(doc.Find(`dt:contains("Index disk")`).Next().Text()); got != humanfmt.BytesUint64(st.Disk.UsedBytes) {
		t.Errorf("dashboard index disk %q, summary %d bytes", got, st.Disk.UsedBytes)
	}
}

// TestSummaryAPI_LatestStatesAndUnpricedChange: a configuration's
// latest run reads building while its build runs and failed once it
// fails, and a change from a run without storage-class data to a priced
// one has a null cost change.
func TestSummaryAPI_LatestStatesAndUnpricedChange(t *testing.T) {
	run := func(bucket, name, run string) inventory.Inventory {
		return inventory.Inventory{SourceBucket: bucket, Name: name, Run: run, ManifestKey: bucket + "/" + name + "/" + run + "/manifest.json"}
	}
	building, failed := run("bld", "nightly", "2026-10-20T03-00Z"), run("bad", "hourly", "2026-10-20T03-00Z")
	priced, unpriced := run("mix", "monthly", "2026-10-20T03-00Z"), run("mix", "monthly", "2026-10-19T03-00Z")
	h := newOverviewHandlers(t,
		extraRun{inv: building}, extraRun{inv: failed},
		extraRun{inv: priced, objs: []costObj{{"a/x", gib, tiers.Standard}}}, extraRun{inv: unpriced})
	registerCostIndex(t, h.ManagerForTest(), unpriced.CompositeID(), nil)
	for _, job := range []jobs.Job{
		{ID: "job-building", InventoryID: building.CompositeID(), Kind: jobs.KindBuild, State: jobs.StateRunning, Stage: "downloading", StartedAt: time.Now()},
		{ID: "job-failed-latest", InventoryID: failed.CompositeID(), Kind: jobs.KindBuild, State: jobs.StateFailed, Error: missingChunkErr, StartedAt: time.Unix(5, 0), FinishedAt: time.Unix(10, 0)},
	} {
		if err := h.ManagerForTest().Register(t.Context(), job.InventoryID, "inv", "s3://dst/manifest.json"); err != nil {
			t.Fatal(err)
		}
		if err := h.JobStoreForTest().Upsert(t.Context(), job); err != nil {
			t.Fatal(err)
		}
	}

	configs := map[string]handlers.SummaryConfiguration{}
	for _, c := range decodeSummary(t, getSummary(t, h)).Configurations {
		configs[c.SourceBucket+"/"+c.Name] = c
	}
	for name, want := range map[string]string{"bld/nightly": "building", "bad/hourly": "failed"} {
		if latest := configs[name].Latest; latest == nil || latest.State != want {
			t.Errorf("%s latest %+v, want state %s", name, latest, want)
		}
	}
	mix := configs["mix/monthly"].Loaded
	if mix == nil || mix.MonthlyCostMicrodollars == nil || mix.Change == nil || mix.Change.SinceRun != unpriced.Run {
		t.Fatalf("mix/monthly loaded %+v, want the priced run with a change since the unpriced one", mix)
	}
	if c := mix.Change.CostDeltaMicrodollars; c != nil {
		t.Errorf("cost change %d, want null: the older run has no storage-class data", *c)
	}
}

// TestSummaryAPI_WithoutDiscovery: with no source configured the
// summary lists nothing, as an empty list rather than null.
func TestSummaryAPI_WithoutDiscovery(t *testing.T) {
	body := getSummary(t, newWiredHandlers(t, nil))
	s := decodeSummary(t, body)
	if s.Status.Discovery.Enabled || s.Total != nil {
		t.Errorf("summary %+v", s)
	}
	for _, want := range []string{`"configurations":[]`, `"total":null`, `"failed_runs":[]`} {
		if !strings.Contains(body, want) {
			t.Errorf("body lacks %s: %s", want, body)
		}
	}
}
