//go:build integration

package server

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/internal/s3test"
	"github.com/eunmann/s3-inv-db/pkg/indexstore"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/rs/zerolog"
)

// TestClientRoundTrip_IndexSource calls the routes that need a source
// through the client, under a base path: refresh, the discovered list,
// the configurations it groups, and a retried build.
func TestClientRoundTrip_IndexSource(t *testing.T) {
	raw := s3test.RawClient(t)
	bucket := s3test.Bucket(t, raw)
	run := indexstore.Run{Source: "src-bucket", Inventory: "daily", Run: "2026-10-24T01-00Z"}
	if err := indexstore.New(raw, bucket).Publish(t.Context(), smallIndex(t), run.Prefix("idx/")); err != nil {
		t.Fatal(err)
	}
	srv, err := New(t.Context(), Config{
		Logger: zerolog.Nop(), PriceTable: pricing.DefaultUSEast1Prices(), DB: testDB(t), BasePath: testBasePath,
		CacheDir: t.TempDir(), IndexSource: "s3://" + bucket + "/idx/", MaxIndexDisk: 1 << 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 30*time.Second)
		defer cancel()
		_ = srv.jobMgr.Shutdown(ctx)
		_ = srv.manager.Close()
	})
	ts := httptest.NewServer(srv.Router())
	t.Cleanup(ts.Close)
	c, err := client.New(ts.URL+testBasePath, client.WithStrictDecoding())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	if got, err := c.Refresh(ctx); err != nil || got.AutoLoad {
		t.Fatalf("Refresh: %+v, %v", got, err)
	}
	found, err := c.Discovered(ctx)
	if err != nil || len(found) != 1 || found[0].Run != run.Run || found[0].FileFormat != inventory.IndexFileFormat || found[0].State != client.StateNotLoaded {
		t.Errorf("Discovered: %+v, %v", found, err)
	}
	cfgs, err := c.Configurations(ctx)
	if err != nil || !cfgs.DiscoveryEnabled || len(cfgs.Configurations) != 1 || cfgs.Configurations[0].Name != run.Inventory || len(cfgs.Configurations[0].Runs) != 1 {
		t.Errorf("Configurations: %+v, %v", cfgs, err)
	}

	id := inventory.ID(run.Source + "/" + run.Inventory + "/" + run.Run)
	if err := srv.manager.Register(ctx, id, run.Inventory, ""); err != nil {
		t.Fatal(err)
	}
	failed := jobs.Job{ID: "job-failed", InventoryID: id, Kind: jobs.KindBuild, State: jobs.StateFailed, Error: "boom"}
	if err := srv.jobStore.Upsert(ctx, failed); err != nil {
		t.Fatal(err)
	}
	if err := c.RetryJob(ctx, string(failed.ID)); err != nil {
		t.Errorf("RetryJob of a failed build: %v", err)
	}
}
