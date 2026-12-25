//go:build integration

package server

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/internal/s3test"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/indexstore"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
	"github.com/rs/zerolog"
)

// newIndexSourceClient serves an index source holding run and returns the
// server, a strict client of it and the index's bucket.
func newIndexSourceClient(t *testing.T, run indexstore.Run) (*Server, *client.Client, string) {
	t.Helper()
	raw := s3test.RawClient(t)
	bucket := s3test.Bucket(t, raw)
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

	return srv, c, bucket
}

// TestClientRoundTrip_IndexSource calls the routes that need a source
// through the client, under a base path: refresh, the discovered list,
// the configurations it groups, and a retried build.
func TestClientRoundTrip_IndexSource(t *testing.T) {
	run := indexstore.Run{Source: "src-bucket", Inventory: "daily", Run: "2026-10-24T01-00Z"}
	srv, c, _ := newIndexSourceClient(t, run)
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

// TestClientRoundTrip_LoadsADiscoveredRun: a run the configurations list
// loads by its ID and is ready to browse when Load returns.
func TestClientRoundTrip_LoadsADiscoveredRun(t *testing.T) {
	run := indexstore.Run{Source: "src-bucket", Inventory: "daily", Run: "2026-10-24T01-00Z"}
	_, c, _ := newIndexSourceClient(t, run)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	cfgs, err := c.Configurations(ctx)
	if err != nil || len(cfgs.Configurations) != 1 {
		t.Fatalf("Configurations: %+v, %v", cfgs, err)
	}
	id := cfgs.Configurations[0].Runs[0].ID
	got, err := c.Load(ctx, id)
	if err != nil || got.State != client.StateLoaded || got.Job == nil || got.Job.ID == "" || got.Job.State != client.JobSucceeded {
		t.Fatalf("Load: %+v (job %+v), %v", got, got.Job, err)
	}
	if _, err := c.Browse(ctx, client.BrowseQuery{InventoryID: id}); err != nil {
		t.Errorf("Browse after Load: %v", err)
	}
	if _, err := c.Load(ctx, id); !errors.Is(err, client.ErrConflict) {
		t.Errorf("Load of a loaded run: %v, want ErrConflict", err)
	}
	if _, err := c.Load(ctx, "src-bucket/daily/2026-10-23T01-00Z"); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("Load of a run S3 doesn't hold: %v, want ErrNotFound", err)
	}
}

// TestClientRoundTrip_LoadOfABrokenRun: a build that fails is Load's
// error, with why, and its job can be retried.
func TestClientRoundTrip_LoadOfABrokenRun(t *testing.T) {
	run := indexstore.Run{Source: "src-bucket", Inventory: "daily", Run: "2026-10-24T01-00Z"}
	_, c, bucket := newIndexSourceClient(t, run)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := c.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	raw := s3test.RawClient(t)
	listed, err := raw.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(run.Prefix("idx/"))})
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range listed.Contents {
		if strings.HasSuffix(*o.Key, "/"+format.ManifestFile) {
			continue
		}
		if _, err := raw.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: o.Key}); err != nil {
			t.Fatal(err)
		}
	}

	id := run.Source + "/" + run.Inventory + "/" + run.Run
	got, err := c.Load(ctx, id)
	if !errors.Is(err, client.ErrLoadFailed) || got.Job == nil || got.Job.State != client.JobFailed || !strings.Contains(err.Error(), got.Job.Error) {
		t.Fatalf("Load: %+v (job %+v), %v; want ErrLoadFailed with the job's error", got, got.Job, err)
	}
	if err := c.RetryJob(ctx, got.Job.ID); err != nil {
		t.Errorf("RetryJob of the failed load: %v", err)
	}
}
