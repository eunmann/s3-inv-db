package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/inventory"
	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/rs/zerolog"
)

// inventoryJSON is info as the API sends it.
func inventoryJSON(info *inventory.Info) client.Inventory {
	return client.Inventory{
		LoadedAt:             info.LoadedAt,
		LastAccessedAt:       info.LastAccessedAt,
		AutoLoadBackoffUntil: info.AutoLoadBackoffUntil,
		LastAutoLoadFailedAt: info.LastAutoLoadFailedAt,
		UserUnloadedAt:       info.UserUnloadedAt,
		Name:                 info.Name,
		Path:                 info.Path,
		State:                client.RunState(info.State),
		Error:                info.Error,
		ID:                   string(info.ID),
		IndexBytes:           info.IndexBytes,
		NodeCount:            info.NodeCount,
		MaxDepth:             info.MaxDepth,
		AutoLoadFailureCount: info.AutoLoadFailureCount,
		LoadDuration:         info.LoadDuration,
		Pinned:               info.Pinned,
		HasTierData:          info.HasTierData,
	}
}

// discoveredJSON is v as the API sends it.
func discoveredJSON(v *inventory.MergedInventory) client.DiscoveredInventory {
	return client.DiscoveredInventory{
		SourceBucket:      v.SourceBucket,
		Name:              v.Name,
		Run:               v.Run,
		ManifestKey:       v.ManifestKey,
		FileFormat:        v.FileFormat,
		CreationTimestamp: v.CreationTimestamp,
		DiscoveryError:    v.Inventory.Error,
		FileCount:         v.FileCount,
		TotalBytes:        v.TotalBytes,
		State:             client.RunState(v.State),
		LoadError:         v.Error,
		NodeCount:         v.NodeCount,
		HasTierData:       v.HasTierData,
	}
}

// ListConfigurationsAPI returns inventory configurations grouped by
// (source bucket, inventory ID). When discovery is enabled the list
// covers every discovered run merged with its current Manager state;
// otherwise it returns whatever's in the Manager keyed by composite
// ID — useful for "list what's loadable" via one round trip.
func (h *Handlers) ListConfigurationsAPI(w http.ResponseWriter, r *http.Request) {
	resp := client.ConfigurationsResponse{DiscoveryEnabled: h.discovery.Enabled()}
	if h.discovery.Enabled() {
		views, err := h.listedRuns(r.Context())
		if err != nil {
			zerolog.Ctx(r.Context()).Error().Err(err).Msg("api configurations discovery")
			WriteJSONError(w, http.StatusBadGateway, "failed to list discovered inventories")

			return
		}
		resp.Configurations = h.groupDiscoveredForAPI(r, views)
	} else {
		resp.Configurations = groupManagerForAPI(h.manager.List())
	}
	WriteJSON(w, http.StatusOK, resp)
}

// groupDiscoveredForAPI maps MergedInventory views into the API shape.
// Same grouping the UI uses, but JSON-tagged + with cache-bytes when
// the loader can measure on-disk size.
func (h *Handlers) groupDiscoveredForAPI(_ *http.Request, views []inventory.MergedInventory) []client.Configuration {
	groups := map[string]int{}
	out := []client.Configuration{}
	for i := range views {
		v := &views[i]
		key := v.ConfigID()
		idx, ok := groups[key]
		if !ok {
			groups[key] = len(out)
			idx = len(out)
			out = append(out, client.Configuration{
				SourceBucket: v.SourceBucket,
				Name:         v.Name,
			})
		}
		run := client.ConfigurationRun{
			ID:          string(v.CompositeID()),
			Run:         v.Run,
			State:       client.RunState(v.State),
			Error:       v.Error,
			NodeCount:   v.NodeCount,
			HasTierData: v.HasTierData,
			ManifestKey: v.ManifestKey,
		}
		if info, ok := h.manager.Get(v.CompositeID()); ok {
			if !info.LoadedAt.IsZero() {
				run.LoadedAt = info.LoadedAt.UTC().Format(time.RFC3339)
			}
			// Prefer Info.IndexBytes (cached at load time) over an
			// on-the-fly cache dir walk: per-row CacheSizeBytes used to
			// dominate page latency on slow filesystems.
			run.CacheBytes = int64(info.IndexBytes)
		}
		out[idx].Runs = append(out[idx].Runs, run)
	}

	return out
}

// groupManagerForAPI groups by parsing the composite ID. Used when
// discovery is disabled (no S3 source configured) — the Manager is
// the only source of truth.
func groupManagerForAPI(all []inventory.Info) []client.Configuration {
	groups := map[string]int{}
	out := []client.Configuration{}
	for i := range all {
		info := all[i]
		p := info.ID.Split()
		src, inv, run := p.Source, p.Inventory, p.Run
		if !p.OK {
			// Fallback for legacy 2-part or hand-registered IDs: bucket
			// them into a single "_other_" group so they remain visible.
			src, inv = "_other_", string(info.ID)
		}
		key := src + "/" + inv
		idx, exists := groups[key]
		if !exists {
			groups[key] = len(out)
			idx = len(out)
			out = append(out, client.Configuration{SourceBucket: src, Name: inv})
		}
		view := client.ConfigurationRun{
			ID:          string(info.ID),
			Run:         run,
			State:       client.RunState(info.State),
			Error:       info.Error,
			NodeCount:   info.NodeCount,
			HasTierData: info.HasTierData,
		}
		if !info.LoadedAt.IsZero() {
			view.LoadedAt = info.LoadedAt.UTC().Format(time.RFC3339)
		}
		out[idx].Runs = append(out[idx].Runs, view)
	}

	return out
}

// maxRegisterBodyBytes caps the registration request body. Three short
// strings (id, name, path) easily fit in 4 KiB; anything bigger is a
// client mistake or an attempted resource exhaustion.
const maxRegisterBodyBytes = 4 * 1024

// RegisterInventoryAPI registers a new inventory.
func (h *Handlers) RegisterInventoryAPI(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRegisterBodyBytes)
	var req client.RegisterInventoryRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		zerolog.Ctx(r.Context()).Debug().Err(err).Msg("invalid register body")
		if bodyTooLarge(err) {
			WriteJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")

			return
		}
		WriteJSONError(w, http.StatusBadRequest, "invalid JSON body")

		return
	}

	if req.ID == "" {
		WriteJSONError(w, http.StatusBadRequest, "id is required")

		return
	}
	if strings.ContainsAny(req.ID, "/?#%") {
		// A registered ID is one path segment that needs no escaping in
		// /api/inventories/{id}/... URLs, and can't pass for a
		// discovered run's src/name/run ID.
		WriteJSONError(w, http.StatusBadRequest, "id must not contain '/', '?', '#', or '%'")

		return
	}
	if req.Name == "" {
		WriteJSONError(w, http.StatusBadRequest, "name is required")

		return
	}
	if req.Path == "" {
		WriteJSONError(w, http.StatusBadRequest, "path is required")

		return
	}

	id := inventory.ID(req.ID)
	if err := h.manager.Register(r.Context(), id, req.Name, req.Path); err != nil {
		if errors.Is(err, inventory.ErrAlreadyExists) {
			WriteJSONError(w, http.StatusConflict, "inventory already exists")

			return
		}
		zerolog.Ctx(r.Context()).Error().Err(err).Msg("failed to register inventory")
		WriteJSONError(w, http.StatusInternalServerError, "failed to register inventory")

		return
	}

	info, ok := h.manager.Get(id)
	if !ok {
		// Concurrent Remove between Register and Get.
		zerolog.Ctx(r.Context()).Warn().Stringer("id", id).Msg("inventory removed concurrently with create")
		WriteJSONError(w, http.StatusGone, "inventory was removed concurrently")

		return
	}
	WriteJSON(w, http.StatusCreated, inventoryJSON(&info))
}

// GetInventoryAPI returns a single inventory by ID.
func (h *Handlers) GetInventoryAPI(w http.ResponseWriter, r *http.Request) {
	id := inventory.ID(pathParam(r, "id"))

	info, exists := h.manager.Get(id)
	if !exists {
		WriteJSONError(w, http.StatusNotFound, "inventory not found")

		return
	}

	WriteJSON(w, http.StatusOK, inventoryJSON(&info))
}

// LoadInventoryAPI loads an inventory index. Build runs under
// WithoutCancel so a navigate-away or htmx-side cancellation doesn't
// poison the state with "context canceled".
func (h *Handlers) LoadInventoryAPI(w http.ResponseWriter, r *http.Request) {
	id := inventory.ID(pathParam(r, "id"))
	loadCtx := context.WithoutCancel(r.Context())
	h.runInventoryOp(w, r, id, "load", func(_ context.Context) error {
		return h.manager.Load(loadCtx, id)
	})
}

// UnloadInventoryAPI unloads an inventory index.
func (h *Handlers) UnloadInventoryAPI(w http.ResponseWriter, r *http.Request) {
	id := inventory.ID(pathParam(r, "id"))
	h.runInventoryOp(w, r, id, "unload", func(ctx context.Context) error {
		return h.manager.Unload(ctx, id)
	})
}

// runInventoryOp runs op against the manager, maps the error space to
// the JSON-API responses Load/Unload share, then returns the post-op
// Info so the client can refresh its view.
func (h *Handlers) runInventoryOp(w http.ResponseWriter, r *http.Request, id inventory.ID, opName string, op func(context.Context) error) {
	if err := op(r.Context()); err != nil {
		switch {
		case errors.Is(err, inventory.ErrNotFound):
			WriteJSONError(w, http.StatusNotFound, "inventory not found")
		case errors.Is(err, inventory.ErrInvalidState):
			WriteJSONError(w, http.StatusConflict, err.Error())
		default:
			zerolog.Ctx(r.Context()).Error().Err(err).Stringer("id", id).Msgf("failed to %s inventory", opName)
			WriteJSONError(w, http.StatusInternalServerError, "failed to "+opName+" inventory")
		}

		return
	}
	info, ok := h.manager.Get(id)
	if !ok {
		zerolog.Ctx(r.Context()).Warn().Stringer("id", id).Msgf("inventory removed concurrently with %s", opName)
		WriteJSONError(w, http.StatusGone, "inventory was removed concurrently")

		return
	}
	WriteJSON(w, http.StatusOK, inventoryJSON(&info))
}

// DeleteInventoryAPI removes an inventory from the manager.
func (h *Handlers) DeleteInventoryAPI(w http.ResponseWriter, r *http.Request) {
	id := inventory.ID(pathParam(r, "id"))

	if err := h.manager.Remove(r.Context(), id); err != nil {
		switch {
		case errors.Is(err, inventory.ErrNotFound):
			WriteJSONError(w, http.StatusNotFound, "inventory not found")
		case errors.Is(err, inventory.ErrInvalidState):
			WriteJSONError(w, http.StatusConflict, err.Error())
		default:
			zerolog.Ctx(r.Context()).Error().Err(err).Stringer("id", id).Msg("failed to delete inventory")
			WriteJSONError(w, http.StatusInternalServerError, "failed to delete inventory")
		}

		return
	}

	WriteJSON(w, http.StatusOK, client.DeleteResponse{Status: "deleted"})
}

// InventoriesData is the typed page data for inventories.html.
type InventoriesData struct {
	Title          string
	S3Source       string
	DiscoveryError string
	Groups         []InventoryGroup
	HasDiscovery   bool
	// AutoLoadRunning: the server runs the auto-load poller, so the
	// per-configuration toggle has an effect.
	AutoLoadRunning bool
}

// SummarySelectors lists every group header's summary, for the one
// background refresh that keeps them current as runs load and unload.
func (d InventoriesData) SummarySelectors() string {
	sels := make([]string, len(d.Groups))
	for i := range d.Groups {
		sels[i] = "#" + d.Groups[i].SummaryID()
	}

	return strings.Join(sels, ",")
}

// InventoryGroup pins one inventory configuration (SourceBucket +
// Name) to all of its discovered runs.
type InventoryGroup struct {
	// Loaded is the newest loaded run, which the header summarizes.
	Loaded           *DiscoveredRowView
	SourceBucket     string
	Name             string
	LastPollAt       string
	LastPollError    string
	PollBackoffUntil string
	// Runs are shown: the latest run and every run that is loaded,
	// building or failed. Older holds the rest, collapsed.
	Runs      []DiscoveredRowView
	Older     []DiscoveredRowView
	Retention uint32
	AutoLoad  bool
	// AutoLoadManaged and RetentionManaged mark settings the config file
	// sets: shown, but not editable here.
	AutoLoadManaged  bool
	RetentionManaged bool
}

// ConfigID returns the "<src>/<inv>" identifier shared by every run in
// the group — handy as a stable HTML id / aria label.
func (g InventoryGroup) ConfigID() string {
	return g.SourceBucket + "/" + g.Name
}

// SummaryID is the id of the header's summary line.
func (g InventoryGroup) SummaryID() string { return "grp-sum-" + domID(g.ConfigID()) }

// TotalRuns counts every discovered run of the configuration.
func (g InventoryGroup) TotalRuns() int { return len(g.Runs) + len(g.Older) }

// InventoriesPage renders the inventories HTML page. The page is
// discovery-centric: when --s3-source or --index-source is set, it lists S3-discovered
// inventories merged with their live load state. When discovery is
// disabled the page surfaces an empty state directing the operator to
// the Dashboard (which shows the Manager's local list directly).
func (h *Handlers) InventoriesPage(w http.ResponseWriter, r *http.Request) {
	data := InventoriesData{
		Title:           "Inventories",
		S3Source:        h.s3SourceURI,
		HasDiscovery:    h.discovery.Enabled(),
		AutoLoadRunning: h.autoLoadRunning,
	}
	if data.HasDiscovery {
		views, _, err := h.discovery.Snapshot(r.Context())
		if err != nil {
			zerolog.Ctx(r.Context()).Error().Err(err).Msg("discover for inventories page")
			data.DiscoveryError = "Failed to list discovered inventories. See server logs for details."
		}
		data.Groups = h.buildInventoryGroups(r.Context(), views)
	}

	h.renderHTML(w, r, "inventories.html", "failed to render inventories page", data)
}

// groupRuns builds every run's row and groups them by configuration, in
// discovery order, each group's runs newest first and linked (Latest,
// Compare with previous).
func (h *Handlers) groupRuns(ctx context.Context, views []inventory.MergedInventory) [][]DiscoveredRowView {
	// One query for every run's latest job, not one per run.
	latest, err := h.latestJobs(ctx)
	if err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Msg("look up latest jobs")
	}
	groupIdx := map[string]int{}
	groups := make([][]DiscoveredRowView, 0, len(views))
	for i := range views {
		var job *jobs.Job
		if j, ok := latest[views[i].CompositeID()]; ok {
			job = &j
		}
		row := h.rowView(views[i], job)
		key := views[i].ConfigID()
		if idx, ok := groupIdx[key]; ok {
			groups[idx] = append(groups[idx], row)

			continue
		}
		groupIdx[key] = len(groups)
		groups = append(groups, []DiscoveredRowView{row})
	}
	for _, runs := range groups {
		sortRunsNewestFirst(runs)
		linkRuns(runs)
	}

	return groups
}

// buildInventoryGroups composes the per-configuration row groups for
// InventoriesPage.
func (h *Handlers) buildInventoryGroups(ctx context.Context, views []inventory.MergedInventory) []InventoryGroup {
	runGroups := h.groupRuns(ctx, views)
	groups := make([]InventoryGroup, 0, len(runGroups))
	for _, runs := range runGroups {
		g := InventoryGroup{SourceBucket: runs[0].SourceBucket, Name: runs[0].Name}
		for i := range runs {
			h.addStats(ctx, &runs[i])
			if g.Loaded == nil && runs[i].Stats != nil {
				g.Loaded = &runs[i]
			}
			if runs[i].prominent() {
				g.Runs = append(g.Runs, runs[i])
			} else {
				g.Older = append(g.Older, runs[i])
			}
		}
		groups = append(groups, g)
	}
	h.annotateGroupsFromConfig(ctx, groups)

	return groups
}

func (h *Handlers) annotateGroupsFromConfig(ctx context.Context, groups []InventoryGroup) {
	// One query for every configuration, not one per group.
	cfgs, err := h.configStore.List(ctx)
	if err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Msg("list configurations for inventories page")

		return
	}
	type configKey struct{ source, name string }
	byKey := make(map[configKey]*inventory.Config, len(cfgs))
	for i := range cfgs {
		byKey[configKey{cfgs[i].Source, cfgs[i].Name}] = &cfgs[i]
	}
	for i := range groups {
		g := &groups[i]
		m := h.managed[g.SourceBucket+"/"+g.Name]
		g.AutoLoadManaged, g.RetentionManaged = m.AutoLoad, m.Retention
		cfg, ok := byKey[configKey{g.SourceBucket, g.Name}]
		if !ok {
			continue
		}
		g.AutoLoad = cfg.AutoLoad
		g.Retention = cfg.RetentionCount
		if !cfg.LastPolledAt.IsZero() {
			g.LastPollAt = cfg.LastPolledAt.UTC().Format(time.RFC3339)
		}
		g.LastPollError = cfg.LastPollError
		if !cfg.PollBackoffUntil.IsZero() {
			g.PollBackoffUntil = cfg.PollBackoffUntil.UTC().Format(time.RFC3339)
		}
	}
}

// errNotListed: S3 hasn't been listed yet.
var errNotListed = errors.New("the inventory source hasn't been listed yet")

// listedRuns is the snapshot's runs for the JSON API, which has no
// place for a notice: until there is a good listing it is an error, not
// a short list.
func (h *Handlers) listedRuns(ctx context.Context) ([]inventory.MergedInventory, error) {
	views, listing, err := h.discovery.Snapshot(ctx)
	switch {
	case err != nil:
		return nil, fmt.Errorf("discovery snapshot: %w", err)
	case !listing.At.IsZero():
		return views, nil
	case listing.Err != nil:
		return nil, listing.Err
	}

	return nil, errNotListed
}

// ListDiscoveredAPI lists inventories under the configured S3 source,
// merging in any current load state. Returns 503 when discovery is not
// configured (server started without --s3-source or --index-source).
func (h *Handlers) ListDiscoveredAPI(w http.ResponseWriter, r *http.Request) {
	views, err := h.listedRuns(r.Context())
	if err != nil {
		if errors.Is(err, inventory.ErrDiscoveryDisabled) {
			WriteJSONError(w, http.StatusServiceUnavailable, "discovery not configured (start the server with --s3-source or --index-source)")

			return
		}
		zerolog.Ctx(r.Context()).Error().Err(err).Msg("discover inventories")
		WriteJSONError(w, http.StatusBadGateway, "failed to discover inventories")

		return
	}
	out := make([]client.DiscoveredInventory, len(views))
	for i := range views {
		out[i] = discoveredJSON(&views[i])
	}
	WriteJSON(w, http.StatusOK, out)
}
