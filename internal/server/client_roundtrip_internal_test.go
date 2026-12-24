package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/rs/zerolog"
)

// Two runs of one configuration: newer changes a/, adds b/ and drops
// c/.
const (
	olderRun = "src/inv/2026-10-23T03-00Z"
	newerRun = "src/inv/2026-10-24T03-00Z"
)

var (
	olderObjects = map[string]uint64{"a/x": 100, "c/gone": 10}
	newerObjects = map[string]uint64{"a/x": 100, "a/y": 50, "b/new": 200}
)

// indexOf builds a loadable index of objects, all STANDARD, and
// returns its directory.
func indexOf(t *testing.T, objects map[string]uint64) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "index")
	agg := extsort.NewAggregator(len(objects)*4, 0)
	for key, size := range objects {
		agg.AddObject(key, size, tiers.Standard)
	}
	rows := agg.Drain()
	extsort.SortPrefixRows(rows)
	b, err := extsort.NewIndexBuilder(dir, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := b.SetPresentTiers(agg.PresentTiers()); err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if err := b.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Finalize(); err != nil {
		t.Fatal(err)
	}

	return dir
}

// newRoundTripServer serves a server under base with olderRun and
// newerRun loaded, and returns it with a client that decodes strictly,
// so a field the client's types lack fails the call.
func newRoundTripServer(t *testing.T, base string) (*Server, *client.Client) {
	t.Helper()
	srv, err := New(t.Context(), Config{
		Logger: zerolog.Nop(), PriceTable: pricing.DefaultUSEast1Prices(), DB: testDB(t), BasePath: base, QueryBatchMax: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = srv.jobMgr.Shutdown(ctx)
		_ = srv.manager.Close()
	})
	for id, objects := range map[inventory.ID]map[string]uint64{olderRun: olderObjects, newerRun: newerObjects} {
		if err := srv.manager.Register(t.Context(), id, "inv", indexOf(t, objects)); err != nil {
			t.Fatal(err)
		}
		if err := srv.manager.Load(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}
	ts := httptest.NewServer(srv.Router())
	t.Cleanup(ts.Close)
	c, err := client.New(ts.URL+base, client.WithStrictDecoding())
	if err != nil {
		t.Fatal(err)
	}

	return srv, c
}

// TestClientRoundTrip calls every JSON route through the client against
// the real router, at the root and under a base path, and checks what
// each answers.
func TestClientRoundTrip(t *testing.T) {
	for _, base := range []string{"", testBasePath} {
		t.Run("base="+base, func(t *testing.T) {
			srv, c := newRoundTripServer(t, base)
			roundTripInventoryReads(t, c)
			roundTripListings(t, c)
			roundTripRegisteredLifecycle(t, c, indexOf(t, map[string]uint64{"p/x": 1}))
			roundTripSettings(t, c)
			roundTripJobs(t, srv, c)
			roundTripErrors(t, c)
		})
	}
}

func roundTripInventoryReads(t *testing.T, c *client.Client) {
	t.Helper()
	ctx := t.Context()
	inv, err := c.Inventory(ctx, newerRun)
	if err != nil || inv.ID != newerRun || inv.State != client.StateLoaded || inv.LoadedAt.IsZero() || inv.NodeCount == 0 {
		t.Errorf("Inventory: %+v, %v", inv, err)
	}

	q := client.StatsQuery{Prefix: "a/", ShowTiers: true, EstimateCost: true}
	for name, get := range map[string]func(context.Context, string, client.StatsQuery) (client.StatsResponse, error){
		"InventoryStats": c.InventoryStats, "Stats": c.Stats,
	} {
		stats, err := get(ctx, newerRun, q)
		if err != nil || stats.ObjectCount != 2 || stats.TotalBytes != 150 || len(stats.TierBreakdown) != 1 ||
			stats.TierBreakdown[0].TierName != "STANDARD" || stats.CostEstimate == nil || stats.CostEstimate.PerTierFormatted["STANDARD"] == "" {
			t.Errorf("%s: %+v, %v", name, stats, err)
		}
	}

	desc, err := c.Descendants(ctx, newerRun, client.DescendantsQuery{Limit: 1, Offset: 1})
	if err != nil || desc.Total != 2 || desc.Limit != 1 || desc.Offset != 1 || len(desc.Descendants) != 1 || desc.Descendants[0].Prefix != "b/" {
		t.Errorf("Descendants: %+v, %v", desc, err)
	}

	for name, top := range map[string]func(context.Context, string, client.TopQuery) (client.TopResponse, error){
		"InventoryTop": c.InventoryTop, "Top": c.Top,
	} {
		got, err := top(ctx, newerRun, client.TopQuery{By: client.TopByBytes})
		if err != nil || got.By != client.TopByBytes || len(got.Results) != 2 || got.Results[0].Prefix != "b/" || got.Results[1].TotalBytes != 150 {
			t.Errorf("%s: %+v, %v", name, got, err)
		}
	}

	batch, err := c.BatchStats(ctx, newerRun, client.BatchStatsRequest{Prefixes: []string{"a/", "zzz/"}, EstimateCost: true})
	if err != nil || batch.InventoryID != newerRun || len(batch.Rows) != 2 || !batch.Rows[0].Found || batch.Rows[0].CostEstimate == nil || batch.Rows[1].Found {
		t.Errorf("BatchStats: %+v, %v", batch, err)
	}
}

func roundTripListings(t *testing.T, c *client.Client) {
	t.Helper()
	ctx := t.Context()
	browse, err := c.Browse(ctx, client.BrowseQuery{InventoryID: newerRun, Sort: "segment"})
	if err != nil || browse.TotalChildren != 2 || len(browse.Children) != 2 || browse.Children[0].Prefix != "a/" ||
		browse.Stats.ObjectCount != 3 || browse.Pagination.Total != 2 || len(browse.Breadcrumbs) != 1 {
		t.Errorf("Browse: %+v, %v", browse, err)
	}

	beside, err := c.Browse(ctx, client.BrowseQuery{InventoryID: newerRun, Sort: "segment", CompareWith: olderRun})
	if err != nil || beside.Before == nil || beside.Before.Prefix == nil || beside.Before.Prefix.TotalBytes != 110 ||
		len(beside.Children) != 2 || beside.Children[0].Before == nil || beside.Children[0].Before.TotalBytes != 100 || beside.Children[1].Before != nil {
		t.Errorf("Browse beside the older run: %+v, %v", beside, err)
	}

	space, err := c.Space(ctx, client.SpaceQuery{InventoryID: newerRun})
	if err != nil || len(space.Parts) != 2 || space.Parts[0].Prefix != "b/" || space.Parts[0].Own.TotalBytes != 200 || space.Total.TotalBytes != 350 || !space.AllDirect {
		t.Errorf("Space: %+v, %v", space, err)
	}

	changes, err := c.Changes(ctx, client.ChangesQuery{From: olderRun, To: newerRun, Limit: 1})
	if err != nil || len(changes.Parts) != 1 || changes.Parts[0].Prefix != "b/" || changes.Parts[0].Status != client.CompareAdded ||
		changes.From.Stats.TotalBytes != 110 || changes.Rest.To.TotalBytes != 150 {
		t.Errorf("Changes: %+v, %v", changes, err)
	}

	cmp, err := c.Compare(ctx, client.CompareQuery{From: olderRun, To: newerRun, Sort: "segment", ShowUnchanged: true})
	statuses := make([]client.CompareStatus, 0, len(cmp.Children))
	for i := range cmp.Children {
		statuses = append(statuses, cmp.Children[i].Status)
	}
	wantStatuses := []client.CompareStatus{client.CompareChanged, client.CompareAdded, client.CompareRemoved}
	if err != nil || !slices.Equal(statuses, wantStatuses) || cmp.StatusCounts != (client.CompareStatusCounts{Added: 1, Removed: 1, Changed: 1}) ||
		cmp.Self.BytesBefore != 110 || cmp.Self.BytesAfter != 350 || !cmp.Self.HasCost {
		t.Errorf("Compare: statuses %v, %+v, %v", statuses, cmp, err)
	}

	cfgs, err := c.Configurations(ctx)
	if err != nil || cfgs.DiscoveryEnabled || len(cfgs.Configurations) != 1 || len(cfgs.Configurations[0].Runs) != 2 ||
		cfgs.Configurations[0].Runs[0].State != client.StateLoaded {
		t.Errorf("Configurations: %+v, %v", cfgs, err)
	}

	budget, err := c.DiskBudget(ctx)
	if err != nil || budget.UsedBytes == 0 {
		t.Errorf("DiskBudget: %+v, %v", budget, err)
	}

	notes, err := c.Notifications(ctx)
	if err != nil || notes.Notifications == nil || len(notes.Notifications) != 0 {
		t.Errorf("Notifications: %+v, %v", notes, err)
	}
}

// roundTripRegisteredLifecycle registers an index, loads, pins, unloads
// and deletes it.
func roundTripRegisteredLifecycle(t *testing.T, c *client.Client, dir string) {
	t.Helper()
	ctx := t.Context()
	inv, err := c.Register(ctx, client.RegisterInventoryRequest{ID: "plain", Name: "Plain", Path: dir})
	if err != nil || inv.ID != "plain" || inv.State != client.StateNotLoaded {
		t.Fatalf("Register: %+v, %v", inv, err)
	}
	if _, err := c.Register(ctx, client.RegisterInventoryRequest{ID: "plain", Name: "Plain", Path: dir}); !errors.Is(err, client.ErrConflict) {
		t.Errorf("Register twice: %v, want ErrConflict", err)
	}
	inv, err = c.Load(ctx, "plain")
	if err != nil || inv.State != client.StateLoaded || inv.LoadDuration <= 0 {
		t.Errorf("Load: %+v, %v", inv, err)
	}
	if _, err := c.Load(ctx, "plain"); !errors.Is(err, client.ErrConflict) {
		t.Errorf("Load a loaded inventory: %v, want ErrConflict", err)
	}
	if err := c.SetPinned(ctx, "plain", true); err != nil {
		t.Errorf("SetPinned: %v", err)
	}
	if inv, err := c.Inventory(ctx, "plain"); err != nil || !inv.Pinned {
		t.Errorf("after SetPinned: %+v, %v", inv, err)
	}
	inv, err = c.Unload(ctx, "plain")
	if err != nil || inv.State != client.StateNotLoaded || inv.UserUnloadedAt.IsZero() || inv.Totals == nil || inv.Totals.ObjectCount != 1 {
		t.Errorf("Unload: %+v, %v", inv, err)
	}
	if err := c.Delete(ctx, "plain"); err != nil {
		t.Errorf("Delete: %v", err)
	}
	if _, err := c.Inventory(ctx, "plain"); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("Inventory after Delete: %v, want ErrNotFound", err)
	}
}

func roundTripSettings(t *testing.T, c *client.Client) {
	t.Helper()
	off := false
	if err := c.SetAutoLoad(t.Context(), "src", "inv", client.AutoLoadSettings{AutoLoad: &off, Retention: 3}); err != nil {
		t.Errorf("SetAutoLoad: %v", err)
	}
	if _, err := c.Refresh(t.Context()); !errors.Is(err, client.ErrUnavailable) {
		t.Errorf("Refresh with no source: %v, want ErrUnavailable", err)
	}
	if _, err := c.Discovered(t.Context()); !errors.Is(err, client.ErrUnavailable) {
		t.Errorf("Discovered with no source: %v, want ErrUnavailable", err)
	}
}

// roundTripJobs cancels a running job, and retries a job that can't be.
func roundTripJobs(t *testing.T, srv *Server, c *client.Client) {
	t.Helper()
	ctx := t.Context()
	running, err := srv.jobMgr.Submit(ctx, olderRun, jobs.KindBuild, func(ctx context.Context, _ func(jobs.Update)) error {
		<-ctx.Done()

		return context.Cause(ctx)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.CancelJob(ctx, string(running.ID)); err != nil {
		t.Errorf("CancelJob: %v", err)
	}
	err = c.CancelJob(ctx, "no-such-job")
	if apiErr, ok := errors.AsType[*client.Error](err); !ok || !errors.Is(err, client.ErrNotFound) || apiErr.Message != "this job is no longer running" {
		t.Errorf("CancelJob unknown: %v, want ErrNotFound with the server's message", err)
	}

	unload := jobs.Job{ID: "job-unload", InventoryID: newerRun, Kind: jobs.KindUnload, State: jobs.StateFailed}
	if err := srv.jobStore.Upsert(ctx, unload); err != nil {
		t.Fatal(err)
	}
	err = c.RetryJob(ctx, string(unload.ID))
	if apiErr, ok := errors.AsType[*client.Error](err); !ok || !errors.Is(err, client.ErrConflict) || apiErr.Message != "only build jobs can be retried" {
		t.Errorf("RetryJob of an unload: %v, want ErrConflict with the server's message", err)
	}
	if err := c.RetryJob(ctx, "no-such-job"); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("RetryJob unknown: %v, want ErrNotFound", err)
	}
}

func roundTripErrors(t *testing.T, c *client.Client) {
	t.Helper()
	ctx := t.Context()
	_, err := c.InventoryStats(ctx, newerRun, client.StatsQuery{Prefix: "zzz/"})
	if apiErr, ok := errors.AsType[*client.Error](err); !ok || !errors.Is(err, client.ErrNotFound) || apiErr.Message != "prefix not found" {
		t.Errorf("stats of a missing prefix: %v, want ErrNotFound with the server's message", err)
	}
	if _, err := c.Inventory(ctx, "src/inv/2026-01-01T00-00Z"); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("unknown inventory: %v, want ErrNotFound", err)
	}
	_, err = c.Compare(ctx, client.CompareQuery{From: olderRun, To: "other/inv/2026-10-24T03-00Z"})
	if apiErr, ok := errors.AsType[*client.Error](err); !ok || apiErr.StatusCode != http.StatusBadRequest {
		t.Errorf("compare across configurations: %v, want 400", err)
	}
	long := strings.Repeat("k", 8<<10)
	if _, err := c.BatchStats(ctx, newerRun, client.BatchStatsRequest{Prefixes: []string{long, long}}); !errors.Is(err, client.ErrTooLarge) {
		t.Errorf("BatchStats over the body limit: %v, want ErrTooLarge", err)
	}
}
