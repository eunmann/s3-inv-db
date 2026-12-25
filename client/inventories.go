package client

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

// RunState is an inventory run's lifecycle state on the server.
type RunState string

// Run states. A run that is unloaded returns to StateNotLoaded: its
// on-disk index is deleted with it.
const (
	StateNotLoaded RunState = "not_loaded"
	StateLoading   RunState = "loading"
	StateLoaded    RunState = "loaded"
	StateError     RunState = "error"
)

// Inventory is one inventory the server manages: a discovered run, ID
// "<source-bucket>/<inventory-name>/<run>", or a registered index.
type Inventory struct {
	LoadedAt             time.Time `json:"loaded_at,omitzero"`
	LastAccessedAt       time.Time `json:"last_accessed_at,omitzero"`
	AutoLoadBackoffUntil time.Time `json:"auto_load_backoff_until,omitzero"`
	LastAutoLoadFailedAt time.Time `json:"last_auto_load_failed_at,omitzero"`
	UserUnloadedAt       time.Time `json:"user_unloaded_at,omitzero"`
	Name                 string    `json:"name"`
	// Path is the index directory on the server.
	Path  string   `json:"path"`
	State RunState `json:"state"`
	// Error is why the last load failed.
	Error                string `json:"error,omitempty"`
	ID                   string `json:"id"`
	IndexBytes           uint64 `json:"index_bytes,omitempty"`
	NodeCount            uint64 `json:"node_count,omitempty"`
	MaxDepth             uint32 `json:"max_depth,omitempty"`
	AutoLoadFailureCount uint32 `json:"auto_load_failure_count,omitempty"`
	// LoadDuration is how long the last successful load took; set only
	// while State is StateLoaded.
	LoadDuration time.Duration `json:"load_duration_ns,omitempty"`
	// Pinned is set for a run loaded by hand: it stays until it is
	// unloaded, never to make room for another.
	Pinned      bool `json:"pinned"`
	HasTierData bool `json:"has_tier_data"`
	// Totals is what the run held when last loaded, kept when it is
	// unloaded; nil before its first load.
	Totals *RunTotals `json:"totals,omitempty"`
	// Job is a discovered run's newest build; nil when it has none.
	Job *Job `json:"job,omitempty"`
}

// JobState is where a Job is.
type JobState string

// Job states. JobAborted is a job a server restart cut off.
const (
	JobQueued    JobState = "queued"
	JobRunning   JobState = "running"
	JobSucceeded JobState = "succeeded"
	JobFailed    JobState = "failed"
	JobCancelled JobState = "cancelled"
	JobAborted   JobState = "aborted"
)

// Job is a background build of a run. CancelJob and RetryJob take its ID.
type Job struct {
	ID    string   `json:"id"`
	State JobState `json:"state"`
	// Error is why it failed.
	Error string `json:"error,omitempty"`
}

func (j *Job) live() bool { return j.State == JobQueued || j.State == JobRunning }

// RunTotals is a whole run's objects, by storage class, at the server's
// current prices.
type RunTotals struct {
	ObjectCount uint64 `json:"object_count"`
	TotalBytes  uint64 `json:"total_bytes"`
	// Noncurrent is the noncurrent versions among the objects; nil when
	// the inventory doesn't say which they are.
	Noncurrent *Amount `json:"noncurrent,omitempty"`
	// TierBreakdown and CostEstimate are empty when the inventory has no
	// StorageClass column.
	TierBreakdown []TierStats   `json:"tier_breakdown,omitempty"`
	CostEstimate  *CostEstimate `json:"cost_estimate,omitempty"`
	Coverage      *Coverage     `json:"coverage,omitempty"`
}

// DiscoveredInventory is one run the server found under its S3 or
// index source, with its load state.
type DiscoveredInventory struct {
	SourceBucket      string `json:"source_bucket"`
	Name              string `json:"inventory_name"`
	Run               string `json:"run"`
	ManifestKey       string `json:"manifest_key"`
	FileFormat        string `json:"file_format,omitempty"`
	CreationTimestamp string `json:"creation_timestamp,omitempty"`
	// DiscoveryError is why listing or reading the run's manifest failed.
	DiscoveryError string   `json:"discovery_error,omitempty"`
	FileCount      int      `json:"file_count,omitempty"`
	TotalBytes     int64    `json:"total_bytes,omitempty"`
	State          RunState `json:"state"`
	// LoadError is why the run's last load failed.
	LoadError   string `json:"load_error,omitempty"`
	NodeCount   uint64 `json:"node_count,omitempty"`
	HasTierData bool   `json:"has_tier_data"`
	// Gone is set for a run that is loaded but no longer in S3.
	Gone bool `json:"gone,omitempty"`
}

// ConfigurationsResponse is GET /api/configurations.
type ConfigurationsResponse struct {
	Configurations   []Configuration `json:"configurations"`
	DiscoveryEnabled bool            `json:"discovery_enabled"`
}

// Configuration is one inventory configuration of a source bucket and
// its runs. Without discovery, registered inventories whose ID is not
// "<src>/<inv>/<run>" are grouped under source bucket "_other_".
type Configuration struct {
	SourceBucket string             `json:"source_bucket"`
	Name         string             `json:"inventory_name"`
	Runs         []ConfigurationRun `json:"runs"`
	// DiscoveryError is why S3 couldn't list the runs; with no Name, why
	// it couldn't list the bucket's configurations.
	DiscoveryError string `json:"discovery_error,omitempty"`
}

// ConfigurationRun is one run of a Configuration.
type ConfigurationRun struct {
	ID    string   `json:"id"`
	Run   string   `json:"run"`
	State RunState `json:"state"`
	Error string   `json:"error,omitempty"`
	// LoadedAt is RFC 3339, in UTC.
	LoadedAt    string `json:"loaded_at,omitempty"`
	ManifestKey string `json:"manifest_key,omitempty"`
	NodeCount   uint64 `json:"node_count,omitempty"`
	// CacheBytes is the loaded index's size on disk.
	CacheBytes  int64 `json:"cache_bytes,omitempty"`
	HasTierData bool  `json:"has_tier_data"`
	// DiscoveryError is why reading the run's manifest failed.
	DiscoveryError string `json:"discovery_error,omitempty"`
	// Gone: S3 no longer lists the run. Once unloaded it can't be loaded
	// again; its Totals stay.
	Gone bool `json:"gone,omitempty"`
	// Totals is as in Inventory.
	Totals *RunTotals `json:"totals,omitempty"`
}

// RegisterInventoryRequest is POST /api/inventories: an index already
// on the server's disk at Path, under an ID of one path segment (no
// '/', '?', '#' or '%').
type RegisterInventoryRequest struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Path string `json:"path"`
}

// DeleteResponse is DELETE /api/inventories/{id}.
type DeleteResponse struct {
	Status string `json:"status"`
}

// RefreshResponse is POST /api/indexes/refresh.
type RefreshResponse struct {
	// AutoLoad reports whether an auto-load poll was started.
	AutoLoad bool `json:"auto_load"`
}

func inventoryPath(id string) string { return "/api/inventories/" + segment(id) }

// Inventory returns one inventory: GET /api/inventories/{id}.
func (c *Client) Inventory(ctx context.Context, id string) (Inventory, error) {
	var out Inventory
	err := c.do(ctx, request{method: http.MethodGet, path: inventoryPath(id), out: &out})

	return out, err
}

// Discovered lists the runs under the server's S3 or index source: GET
// /api/discovered. ErrUnavailable when neither is configured.
func (c *Client) Discovered(ctx context.Context) ([]DiscoveredInventory, error) {
	var out []DiscoveredInventory
	err := c.do(ctx, request{method: http.MethodGet, path: "/api/discovered", out: &out})

	return out, err
}

// Configurations lists every configuration and its runs: GET
// /api/configurations.
func (c *Client) Configurations(ctx context.Context) (ConfigurationsResponse, error) {
	var out ConfigurationsResponse
	err := c.do(ctx, request{method: http.MethodGet, path: "/api/configurations", out: &out})

	return out, err
}

// Register adds an index on the server's disk: POST /api/inventories.
// ErrConflict when the ID is taken.
func (c *Client) Register(ctx context.Context, req RegisterInventoryRequest) (Inventory, error) {
	var out Inventory
	err := c.do(ctx, request{method: http.MethodPost, path: "/api/inventories", in: req, out: &out})

	return out, err
}

// Load loads an inventory and waits until it is loaded: POST
// /api/inventories/{id}/load. A discovered run is built in the
// background, or joined when it is being built: ErrLoadFailed when that
// fails or is cancelled. When ctx ends first the build goes on; the
// returned Inventory's Job says which it is. ErrNotFound for a run S3
// doesn't hold, ErrConflict when it is already loaded.
func (c *Client) Load(ctx context.Context, id string) (Inventory, error) {
	var out Inventory
	if err := c.do(ctx, request{method: http.MethodPost, path: inventoryPath(id) + "/load", out: &out}); err != nil || out.Job == nil {
		return out, err
	}
	for wait := firstLoadPoll; out.Job.live(); wait = min(2*wait, maxLoadPoll) {
		select {
		case <-ctx.Done():
			return out, fmt.Errorf("client: wait for %s to load: %w", id, ctx.Err())
		case <-time.After(wait):
		}
		now, err := c.Inventory(ctx, id)
		if err != nil {
			return out, err
		}
		if now.Job == nil {
			return now, fmt.Errorf("%w: %s: the server lost job %s", ErrLoadFailed, id, out.Job.ID)
		}
		out = now
	}
	if out.Job.State != JobSucceeded {
		return out, fmt.Errorf("%w: %s: build %s: %s", ErrLoadFailed, id, out.Job.State, out.Job.Error)
	}

	return out, nil
}

const (
	firstLoadPoll = 100 * time.Millisecond
	maxLoadPoll   = 2 * time.Second
)

// Unload unloads an inventory; a discovered run's index is deleted from
// disk: POST /api/inventories/{id}/unload.
func (c *Client) Unload(ctx context.Context, id string) (Inventory, error) {
	var out Inventory
	err := c.do(ctx, request{method: http.MethodPost, path: inventoryPath(id) + "/unload", out: &out})

	return out, err
}

// Delete removes an inventory; a discovered run's index is deleted
// from disk: DELETE /api/inventories/{id}. ErrConflict while it is
// loading.
func (c *Client) Delete(ctx context.Context, id string) error {
	return c.do(ctx, request{method: http.MethodDelete, path: inventoryPath(id), out: &DeleteResponse{}})
}

// Refresh lists the server's source now and starts an auto-load poll:
// POST /api/indexes/refresh. ErrUnavailable with no source configured.
func (c *Client) Refresh(ctx context.Context) (RefreshResponse, error) {
	var out RefreshResponse
	err := c.do(ctx, request{method: http.MethodPost, path: "/api/indexes/refresh", out: &out})

	return out, err
}

// CancelJob cancels a running build job: POST /api/jobs/{id}/cancel.
// ErrNotFound when the job is no longer running.
func (c *Client) CancelJob(ctx context.Context, jobID string) error {
	return c.do(ctx, request{method: http.MethodPost, path: "/api/jobs/" + segment(jobID) + "/cancel"})
}

// RetryJob starts a new build for the run of a build job that failed
// or was cancelled: POST /api/jobs/{id}/retry. ErrNotFound when there
// is no such job, ErrConflict when it is not a build, is still running
// or succeeded.
func (c *Client) RetryJob(ctx context.Context, jobID string) error {
	return c.do(ctx, request{method: http.MethodPost, path: "/api/jobs/" + segment(jobID) + "/retry"})
}
