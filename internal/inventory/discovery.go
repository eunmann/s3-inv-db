package inventory

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/eunmann/s3-inv-db/pkg/extsort/events"
	"github.com/rs/zerolog"
	"golang.org/x/sync/singleflight"
)

// Discoverer is the subset of s3disco.Discoverer that Discovery
// uses. Defined here so the service can be unit-tested with a fake and
// so this package doesn't import s3disco (the dependency runs the
// other way: s3disco constructs Inventory values defined here).
type Discoverer interface {
	List(ctx context.Context) ([]Inventory, error)
	Find(ctx context.Context, srcBucket, invID, run string) (Inventory, error)
	Bucket() string
}

// CacheKey identifies one inventory run's on-disk cache. The three
// fields appear together in every cache-facing method; folding them
// into a struct removes the silent-swap hazard of three adjacent
// positional strings. Defined in the inventory package because
// IndexBuilder lives here and is implemented by the loader.
type CacheKey struct {
	SourceBucket string
	InventoryID  string
	Run          string
}

// Valid reports whether the key's three identity fields are non-empty.
func (k CacheKey) Valid() bool {
	return k.SourceBucket != "" && k.InventoryID != "" && k.Run != ""
}

// IndexBuilder is the subset of loader.Loader that Discovery uses.
type IndexBuilder interface {
	BuildWith(ctx context.Context, key CacheKey, manifestURI string, onProgress events.ProgressFunc, eventBus *events.Bus) (string, error)
}

// MergedInventory is one discovered inventory plus its live load state
// from the local Catalog. Handlers and templates consume this directly;
// the join logic doesn't belong at the HTTP layer.
//
// Inventory.Error is why discovery couldn't read the run or list its
// configuration; Error is why its last load failed.
type MergedInventory struct {
	Inventory

	State       State
	Error       string
	NodeCount   uint64
	HasTierData bool
	// Totals is what the run held when last loaded, nil before that.
	Totals *RunTotals
	// Gone: the server knows the run, but S3 no longer lists it.
	Gone bool
}

func (m *MergedInventory) overlay(info *Info) {
	m.State = info.State
	m.Error = info.Error
	m.NodeCount = info.NodeCount
	m.HasTierData = info.HasTierData
	m.Totals = info.Totals
}

// Listing is how the last S3 listings went.
type Listing struct {
	// At is when the last good listing was taken; zero before the first.
	At time.Time
	// FailedAt and Err are the newest listing's failure; zero when it
	// succeeded.
	FailedAt time.Time
	Err      error
}

// Pending: no listing has ended yet, well or badly.
func (l Listing) Pending() bool { return l.At.IsZero() && l.Err == nil }

// GatedLoadOptions mirrors the fields of internal/loadcontrol.Options.
// Duplicated here so Discovery doesn't import the gate package
// (the gate already imports this one).
type GatedLoadOptions struct {
	// Admitted, if set, is called once the load has its disk reserved,
	// before the build. A refused load never calls it.
	Admitted      func()
	EstimateBytes uint64
	Force         bool
	Pin           bool
}

// GatedLoadFunc runs a build under the disk-budget planner. Optional —
// when set via SetGate, LoadWith routes through this func so loads
// honour the global byte cap.
type GatedLoadFunc func(ctx context.Context, id ID, build BuildFunc, opts GatedLoadOptions) error

// ManifestSize is what a run's manifest says a load reads: its data
// files' format and total size. A published index's FileFormat is
// IndexFileFormat and its DataBytes the index's own size.
type ManifestSize struct {
	FileFormat string
	DataBytes  uint64
}

// ManifestSizeFunc reads the manifest at key before anything is
// downloaded.
type ManifestSizeFunc func(ctx context.Context, bucket, key string) (ManifestSize, error)

// IndexRatios keeps each configuration's learned IndexRatio across
// restarts. RatioStore implements it.
type IndexRatios interface {
	IndexRatio(ctx context.Context, source, name string) (IndexRatio, error)
	RecordIndexRatio(ctx context.Context, source, name string, r IndexRatio) error
}

// Discovery orchestrates the inventory use cases that span the
// Catalog (in-memory state), the Discoverer (S3 listing of available
// inventories), and the IndexBuilder (on-disk index materialisation).
//
// When discovery is unconfigured (--s3-source and --index-source
// unset) the service is constructed without WithBackend — Enabled()
// reports false and every method returns ErrDiscoveryDisabled via the
// disabled discoverer/builder shims rather than via per-call nil
// checks.
type Discovery struct {
	listing    Listing
	discoverer Discoverer
	builder    IndexBuilder
	onListing  func(configs []string)
	gate       GatedLoadFunc
	sizer      ManifestSizeFunc
	ratios     IndexRatios
	manager    *Catalog
	bgStop     chan struct{}
	fit        func(id ID, estimate uint64) (LoadFit, error)
	bgClock    func() time.Time
	cacheViews []MergedInventory
	refreshSF  singleflight.Group
	bgWG       sync.WaitGroup
	cacheMu    sync.RWMutex
	bgMu       sync.Mutex
	enabled    bool
}

// disabledDiscoverer is the placeholder Discoverer a Discovery holds
// until WithBackend replaces it. Every call returns ErrDiscoveryDisabled
// so handlers don't need per-call nil checks on the service.
type disabledDiscoverer struct{}

func (disabledDiscoverer) List(context.Context) ([]Inventory, error) {
	return nil, ErrDiscoveryDisabled
}

func (disabledDiscoverer) Find(context.Context, string, string, string) (Inventory, error) {
	return Inventory{}, ErrDiscoveryDisabled
}
func (disabledDiscoverer) Bucket() string { return "" }

type disabledBuilder struct{}

func (disabledBuilder) BuildWith(context.Context, CacheKey, string, events.ProgressFunc, *events.Bus) (string, error) {
	return "", ErrDiscoveryDisabled
}

// refreshKey is the singleflight key for cold-start Refresh dedupe in
// Snapshot. Constant because Refresh is process-global.
const refreshKey = "discovery-refresh"

// DiscoveryOption configures a Discovery at construction.
type DiscoveryOption func(*Discovery)

// WithBackend enables the Discovery by wiring a Discoverer + IndexBuilder.
// Without it, the Discovery is constructed with disabled stand-ins and
// Enabled() reports false.
func WithBackend(discoverer Discoverer, builder IndexBuilder) DiscoveryOption {
	return func(d *Discovery) {
		d.discoverer = discoverer
		d.builder = builder
		d.enabled = true
	}
}

// WithGate attaches a GatedLoadFunc + ManifestSizeFunc. When both are
// set, LoadWith routes through the gate so disk-budget rules apply.
func WithGate(gate GatedLoadFunc, sizer ManifestSizeFunc) DiscoveryOption {
	return func(d *Discovery) {
		d.gate = gate
		d.sizer = sizer
	}
}

// LoadFit says whether a load by hand would be admitted.
type LoadFit struct {
	// NeedBytes is the index's estimated size, FreeBytes the most the
	// load could have after unloading every run it may.
	NeedBytes uint64
	FreeBytes uint64
	Fits      bool
	// VolumeShort: the budget has room, but the volume can't hold the
	// index beside the runs it replaces. FreeBytes is then the volume's.
	VolumeShort bool
}

// WithFit lets Fit foresee what the gate attached with WithGate answers.
func WithFit(fit func(id ID, estimate uint64) (LoadFit, error)) DiscoveryOption {
	return func(d *Discovery) { d.fit = fit }
}

// WithIndexRatios has gated loads record each configuration's measured
// index ratio in ratios and estimate its later runs from it. Without
// it every inventory load gets its format's conservative estimate.
func WithIndexRatios(ratios IndexRatios) DiscoveryOption {
	return func(d *Discovery) {
		d.ratios = ratios
	}
}

// WithOnListing registers fn to be told when a listing changes what
// Snapshot returns: with the ids of the configurations whose runs
// changed, or with "" when configurations came or went or listing
// started or stopped failing.
func WithOnListing(fn func(configs []string)) DiscoveryOption {
	return func(d *Discovery) { d.onListing = fn }
}

// NewDiscovery constructs a Discovery. Without WithBackend, the service
// is disabled (every method returns ErrDiscoveryDisabled) so callers
// can treat Discovery as a non-nil dependency.
func NewDiscovery(mgr *Catalog, opts ...DiscoveryOption) *Discovery {
	d := &Discovery{
		manager:    mgr,
		discoverer: disabledDiscoverer{},
		builder:    disabledBuilder{},
		bgClock:    time.Now,
		enabled:    false,
	}
	for _, opt := range opts {
		opt(d)
	}

	return d
}

// ErrDiscoveryDisabled is returned by methods that require S3 discovery
// to be configured.
var ErrDiscoveryDisabled = errors.New("discovery not configured")

// ErrRunNotFound is returned by Discoverer.Find when the requested run
// isn't present under the (source, inventory) configuration.
var ErrRunNotFound = errors.New("run not found")

// ErrInvalidName is returned by Discoverer.Find when the source or
// inventory name falls outside the AWS naming charsets.
var ErrInvalidName = errors.New("invalid source or inventory name")

// ErrNoRun is returned by Prepare/Load when the supplied Inventory has
// an empty Run — the operation needs a specific timestamped run to
// register or build. Callers wrap it with the config ID for context.
var ErrNoRun = errors.New("inventory has no run")

// Enabled reports whether discovery is configured.
func (d *Discovery) Enabled() bool { return d.enabled }

// List lists the S3 source now, updates what Snapshot serves, and
// returns the runs.
func (d *Discovery) List(ctx context.Context) ([]MergedInventory, error) {
	if err := d.Refresh(ctx); err != nil {
		return nil, err
	}
	views, _, err := d.Snapshot(ctx)

	return views, err
}

// coldListWait bounds how long a Snapshot waits for the first listing.
const coldListWait = 5 * time.Second

// Snapshot returns every run S3 listed, and every loaded or loading run
// it didn't, with the catalog's current state, and how the listing went.
// The listing comes from the cache; only before the first one ends does
// Snapshot wait for it, up to coldListWait. A failed listing isn't an
// error here: the runs of the last good one, if any, are returned with
// the failure in Listing.
func (d *Discovery) Snapshot(ctx context.Context) ([]MergedInventory, Listing, error) {
	if !d.enabled {
		return nil, Listing{}, ErrDiscoveryDisabled
	}
	d.cacheMu.RLock()
	pending := d.listing.Pending()
	d.cacheMu.RUnlock()
	if pending {
		d.awaitFirstListing(ctx)
	}
	d.cacheMu.RLock()
	out := make([]MergedInventory, len(d.cacheViews))
	copy(out, d.cacheViews)
	listing := d.listing
	d.cacheMu.RUnlock()

	return d.overlayCatalog(out, listing), listing, nil
}

func (d *Discovery) awaitFirstListing(ctx context.Context) {
	// Shared, so it outlives the request that happened to start it.
	detached := context.WithoutCancel(ctx)
	done := d.refreshSF.DoChan(refreshKey, func() (any, error) { return nil, d.Refresh(detached) })
	timeout := time.NewTimer(coldListWait)
	defer timeout.Stop()
	select {
	case <-done:
	case <-timeout.C:
	case <-ctx.Done():
	}
}

// overlayCatalog puts the catalog's current state on the listed runs and
// appends the runs it holds that views lacks.
func (d *Discovery) overlayCatalog(views []MergedInventory, listing Listing) []MergedInventory {
	infos := d.manager.List()
	held := make(map[ID]*Info, len(infos))
	for i := range infos {
		held[infos[i].ID] = &infos[i]
	}
	unlistable := map[string]bool{} // sources and configurations S3 failed to list
	for i := range views {
		v := &views[i]
		id := v.CompositeID()
		if info, ok := held[id]; ok {
			v.overlay(info)
			delete(held, id)
		}
		if failedListing(v) {
			unlistable[v.ConfigID()] = true
		}
	}
	extra := make([]MergedInventory, 0, len(held))
	for id, info := range held {
		p := id.Split()
		if !p.OK || !info.State.IsLoaded() && !info.State.IsLoading() {
			continue
		}
		m := MergedInventory{SourceBucket: p.Source, Name: p.Inventory, Run: p.Run}
		m.overlay(info)
		m.Gone = !listing.At.IsZero() && !unlistable[m.ConfigID()] && !unlistable[p.Source+"/"]
		extra = append(extra, m)
	}
	slices.SortFunc(extra, func(a, b MergedInventory) int {
		return cmp.Compare(a.CompositeID(), b.CompositeID())
	})

	return append(views, extra...)
}

// Past returns the runs a snapshot leaves out: unloaded and not listed,
// but with the totals of their last load. Those whose configuration a good
// listing covered are gone, and can't be loaded again.
func (d *Discovery) Past(snapshot []MergedInventory, listing Listing) []MergedInventory {
	shown := make(map[ID]bool, len(snapshot))
	unlistable := map[string]bool{}
	for i := range snapshot {
		v := &snapshot[i]
		shown[v.CompositeID()] = true
		if failedListing(v) {
			unlistable[v.ConfigID()] = true
		}
	}
	var out []MergedInventory
	infos := d.manager.List()
	for i := range infos {
		p := infos[i].ID.Split()
		if !p.OK || infos[i].Totals == nil || shown[infos[i].ID] {
			continue
		}
		m := MergedInventory{SourceBucket: p.Source, Name: p.Inventory, Run: p.Run}
		m.overlay(&infos[i])
		m.Gone = !listing.At.IsZero() && !unlistable[m.ConfigID()] && !unlistable[p.Source+"/"]
		out = append(out, m)
	}
	slices.SortFunc(out, func(a, b MergedInventory) int { return cmp.Compare(a.CompositeID(), b.CompositeID()) })

	return out
}

// Refresh runs a live List and stores the result in the snapshot. The
// previous snapshot is preserved on error so consumers continue to see
// the last-known-good views instead of falling back to empty.
func (d *Discovery) Refresh(ctx context.Context) error {
	if !d.enabled {
		return ErrDiscoveryDisabled
	}
	discovered, err := d.discoverer.List(ctx)
	if err != nil {
		err = fmt.Errorf("discover: %w", err)
		if ctx.Err() != nil {
			return err // the caller gave up; that says nothing about S3
		}
	}
	views := make([]MergedInventory, len(discovered))
	for i := range discovered {
		views[i] = MergedInventory{Inventory: discovered[i], State: StateNotLoaded}
	}
	now := d.now()
	d.cacheMu.Lock()
	before, was := d.cacheViews, d.listing
	if err != nil {
		d.listing.Err, d.listing.FailedAt = err, now
	} else {
		d.cacheViews = keepUnlisted(before, views)
		d.listing = Listing{At: now}
	}
	changed := changedConfigs(before, d.cacheViews)
	if (was.Err != nil) != (err != nil) || was.Pending() {
		changed = []string{""}
	}
	d.cacheMu.Unlock()
	if len(changed) > 0 && d.onListing != nil {
		d.onListing(changed)
	}

	return err
}

// failedListing: v stands for a configuration, or with no name a whole
// source, that S3 failed to list.
func failedListing(v *MergedInventory) bool { return v.Run == "" && v.Inventory.Error != "" }

// keepUnlisted adds to a new listing the runs the previous one had of
// each configuration and source the new one failed to list.
func keepUnlisted(before, after []MergedInventory) []MergedInventory {
	out := after
	for i := range after {
		if !failedListing(&after[i]) {
			continue
		}
		for j := range before {
			b := &before[j]
			if failedListing(b) || b.SourceBucket != after[i].SourceBucket {
				continue
			}
			if after[i].Name == "" || b.Name == after[i].Name {
				out = append(out, *b)
			}
		}
	}

	return out
}

// changedConfigs returns the configurations whose listed runs differ
// between two listings, or just "" when the configurations themselves
// do.
func changedConfigs(before, after []MergedInventory) []string {
	group := func(views []MergedInventory) map[string][]Inventory {
		out := map[string][]Inventory{}
		for i := range views {
			id := views[i].ConfigID()
			out[id] = append(out[id], views[i].Inventory)
		}

		return out
	}
	old, cur := group(before), group(after)
	if len(old) != len(cur) {
		return []string{""}
	}
	var changed []string
	for id, runs := range cur {
		prev, ok := old[id]
		if !ok {
			return []string{""}
		}
		if !slices.Equal(prev, runs) {
			changed = append(changed, id)
		}
	}
	slices.Sort(changed)

	return changed
}

// Start launches a background goroutine that refreshes at once and then
// every `interval`, so the server can listen while S3 is walked. A
// Snapshot that comes before the first refresh finishes shares it (the
// cold path joins the same refresh). Ticker drift is acceptable.
// Refresh errors are logged at warn level via the supplied logger (nil
// disables logging).
//
// Start is a no-op when discovery is disabled. Calling Start a second
// time without Stop in between is also a no-op.
func (d *Discovery) Start(ctx context.Context, interval time.Duration, logger *zerolog.Logger) {
	if !d.enabled || interval <= 0 {
		return
	}
	d.bgMu.Lock()
	if d.bgStop != nil {
		d.bgMu.Unlock()

		return
	}
	stop := make(chan struct{})
	d.bgStop = stop
	d.bgMu.Unlock()

	d.bgWG.Add(1)
	go d.runRefresher(ctx, interval, stop, logger)
}

func (d *Discovery) runRefresher(ctx context.Context, interval time.Duration, stop <-chan struct{}, logger *zerolog.Logger) {
	defer d.bgWG.Done()
	_, err, _ := d.refreshSF.Do(refreshKey, func() (any, error) {
		return nil, d.Refresh(ctx)
	})
	if err != nil && logger != nil {
		logger.Warn().Err(err).Msg("discovery: initial refresh failed; serving empty snapshot until next tick")
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case <-t.C:
			if err := d.Refresh(ctx); err != nil && logger != nil {
				logger.Warn().Err(err).Msg("discovery: background refresh failed; serving last good snapshot")
			}
		}
	}
}

// Stop signals the background refresher to exit and waits for it. Safe
// to call without a matching Start.
func (d *Discovery) Stop() {
	d.bgMu.Lock()
	stop := d.bgStop
	d.bgStop = nil
	d.bgMu.Unlock()
	if stop == nil {
		return
	}
	close(stop)
	d.bgWG.Wait()
}

func (d *Discovery) cachedRun(src, id, run string) (Inventory, bool) {
	if run == "" {
		return Inventory{}, false
	}
	d.cacheMu.RLock()
	defer d.cacheMu.RUnlock()
	for i := range d.cacheViews {
		inv := &d.cacheViews[i].Inventory
		if inv.SourceBucket != src || inv.Name != id || inv.Run != run {
			continue
		}
		if inv.FileFormat == "" || inv.Error != "" {
			return Inventory{}, false
		}

		return *inv, true
	}

	return Inventory{}, false
}

func (d *Discovery) now() time.Time {
	return d.bgClock()
}

// Find returns a single discovered inventory run by source bucket, ID,
// and run timestamp. A run the cached snapshot holds with its manifest
// read is served from it: discovered rows re-render on every SSE row
// event and every few seconds while busy, and each Discoverer lookup
// costs S3 requests. Any other run (one the snapshot lacks, one whose
// manifest the List did not fetch or failed to read, or an empty run,
// meaning "latest") goes to the Discoverer.
func (d *Discovery) Find(ctx context.Context, src, id, run string) (Inventory, error) {
	if inv, ok := d.cachedRun(src, id, run); ok {
		return inv, nil
	}
	inv, err := d.discoverer.Find(ctx, src, id, run)
	if err != nil {
		return inv, fmt.Errorf("find: %w", err)
	}

	return inv, nil
}

// PrepareDiscovered registers (if needed) one inventory run in the
// Catalog without performing a build. Each run gets its own composite
// ID; multiple runs of the same configuration can coexist as independent
// entries.
func (d *Discovery) PrepareDiscovered(ctx context.Context, disc Inventory) error {
	if !d.Enabled() {
		return ErrDiscoveryDisabled
	}
	if disc.Run == "" {
		return fmt.Errorf("prepare inventory %s: %w", disc.ConfigID(), ErrNoRun)
	}
	composite := disc.CompositeID()
	manifestURI := fmt.Sprintf("s3://%s/%s", d.discoverer.Bucket(), disc.ManifestKey)
	displayName := fmt.Sprintf("%s/%s @ %s", disc.SourceBucket, disc.Name, disc.Run)
	if err := d.manager.Register(ctx, composite, displayName, manifestURI); err != nil &&
		!errors.Is(err, ErrAlreadyExists) {
		return fmt.Errorf("register: %w", err)
	}
	d.noteRun(disc)

	return nil
}

// noteRun adds a run S3 was just seen to hold to the cached listing, so
// loading one newer than the listing doesn't show it as gone.
func (d *Discovery) noteRun(disc Inventory) {
	d.cacheMu.Lock()
	defer d.cacheMu.Unlock()
	id := disc.CompositeID()
	if d.listing.At.IsZero() || slices.ContainsFunc(d.cacheViews, func(v MergedInventory) bool { return v.CompositeID() == id }) {
		return
	}
	d.cacheViews = append(slices.Clip(d.cacheViews), MergedInventory{Inventory: disc, State: StateNotLoaded})
}

// Load is LoadWith with no progress callback or event bus.
func (d *Discovery) Load(ctx context.Context, disc Inventory) error {
	return d.LoadWith(ctx, disc, nil, nil)
}

// LoadWith registers (if not already) and triggers a build+open for a
// specific inventory run. Routes through the disk-budget gate when one
// has been attached via SetGate; otherwise calls the manager directly
// (which the gate's tests and dev-mode setups depend on). The
// onProgress callback, if non-nil, receives stage transitions and
// per-chunk quantitative progress. The ctx threads through to the
// builder — cancellation kills the build.
func (d *Discovery) LoadWith(ctx context.Context, disc Inventory, onProgress events.ProgressFunc, eventBus *events.Bus) error {
	return d.loadInternal(ctx, disc, onProgress, eventBus, GatedLoadOptions{Pin: true})
}

// AutoLoadWith is LoadWith without the Pin flag — used by the
// auto-loader so the discovered run remains eligible for future
// eviction. Routes through the gate just like LoadWith; admitted is
// GatedLoadOptions.Admitted.
func (d *Discovery) AutoLoadWith(ctx context.Context, disc Inventory, onProgress events.ProgressFunc, eventBus *events.Bus, admitted func()) error {
	return d.loadInternal(ctx, disc, onProgress, eventBus, GatedLoadOptions{Admitted: admitted})
}

func (d *Discovery) loadInternal(ctx context.Context, disc Inventory, onProgress events.ProgressFunc, eventBus *events.Bus, opts GatedLoadOptions) error {
	if !d.Enabled() {
		return ErrDiscoveryDisabled
	}
	if disc.Run == "" {
		return fmt.Errorf("load inventory %s: %w", disc.ConfigID(), ErrNoRun)
	}
	composite := disc.CompositeID()
	manifestURI := fmt.Sprintf("s3://%s/%s", d.discoverer.Bucket(), disc.ManifestKey)
	displayName := fmt.Sprintf("%s/%s @ %s", disc.SourceBucket, disc.Name, disc.Run)
	if err := d.manager.Register(ctx, composite, displayName, manifestURI); err != nil &&
		!errors.Is(err, ErrAlreadyExists) {
		return fmt.Errorf("register: %w", err)
	}
	build := func(c context.Context, _ Info) (string, error) {
		return d.builder.BuildWith(c, CacheKey{
			SourceBucket: disc.SourceBucket,
			InventoryID:  disc.Name,
			Run:          disc.Run,
		}, manifestURI, onProgress, eventBus)
	}
	if d.gate == nil {
		// No budget — manager direct. Pin manual loads.
		if opts.Pin {
			return d.manager.LoadWith(ctx, composite, build)
		}

		return d.manager.AutoLoad(ctx, composite, build)
	}
	size, sized := d.manifestSize(ctx, disc)
	if sized {
		opts.EstimateBytes = EstimateIndexBytes(size.FileFormat, size.DataBytes, d.learnedRatio(ctx, disc, size))
	}
	if err := d.gate(ctx, composite, build, opts); err != nil {
		return fmt.Errorf("gated load %s: %w", composite, err)
	}
	if sized {
		d.recordRatio(ctx, disc, size)
	}

	return nil
}

// Fit says whether a load of disc by hand would be admitted now, from
// what its listing says about its size. It fits when that isn't known, as
// a load then finds out.
func (d *Discovery) Fit(ctx context.Context, disc Inventory) LoadFit {
	if d.fit == nil || disc.FileFormat == "" || disc.Error != "" || disc.TotalBytes <= 0 {
		return LoadFit{Fits: true}
	}
	size := ManifestSize{FileFormat: disc.FileFormat, DataBytes: uint64(disc.TotalBytes)}
	fit, err := d.fit(disc.CompositeID(), EstimateIndexBytes(size.FileFormat, size.DataBytes, d.learnedRatio(ctx, disc, size)))
	if err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Str("config", disc.ConfigID()).Msg("foresee disk budget")

		return LoadFit{Fits: true}
	}

	return fit
}

// learnedRatio is the index ratio disc's configuration last measured,
// or none: for a published index, whose size is exact, or when the
// lookup fails, which leaves the load the conservative estimate.
func (d *Discovery) learnedRatio(ctx context.Context, disc Inventory, size ManifestSize) IndexRatio {
	if d.ratios == nil || size.FileFormat == IndexFileFormat {
		return IndexRatio{}
	}
	r, err := d.ratios.IndexRatio(ctx, disc.SourceBucket, disc.Name)
	if err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Str("config", disc.ConfigID()).Msg("read learned index ratio; estimating conservatively")

		return IndexRatio{}
	}

	return r
}

// recordRatio stores the ratio of disc's built index to its inventory
// data as its configuration's latest. A failure costs only estimate
// precision, so it is logged, not returned.
func (d *Discovery) recordRatio(ctx context.Context, disc Inventory, size ManifestSize) {
	if d.ratios == nil || size.FileFormat == IndexFileFormat || size.DataBytes == 0 {
		return
	}
	info, ok := d.manager.Get(disc.CompositeID())
	if !ok || info.State != StateLoaded || info.IndexBytes == 0 {
		return
	}
	r := IndexRatio{FileFormat: size.FileFormat, Ratio: float64(info.IndexBytes) / float64(size.DataBytes)}
	if err := d.ratios.RecordIndexRatio(context.WithoutCancel(ctx), disc.SourceBucket, disc.Name, r); err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Str("config", disc.ConfigID()).Msg("record learned index ratio")
	}
}

// manifestSize is what disc's manifest says its load reads: from disc
// when discovery already read the manifest, else fetched by the sizer.
// False when the fetch fails: the load then reserves nothing and the
// gate settles it at its built size, evicting or refusing then, so a
// transient manifest fetch hiccup doesn't lose the load.
func (d *Discovery) manifestSize(ctx context.Context, disc Inventory) (ManifestSize, bool) {
	if disc.FileFormat != "" && disc.Error == "" && disc.TotalBytes > 0 {
		return ManifestSize{FileFormat: disc.FileFormat, DataBytes: uint64(disc.TotalBytes)}, true
	}
	if d.sizer == nil {
		return ManifestSize{}, false
	}
	size, err := d.sizer(ctx, d.discoverer.Bucket(), disc.ManifestKey)
	if err != nil {
		return ManifestSize{}, false
	}

	return size, true
}
