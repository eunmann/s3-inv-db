package inventory_test

import (
	"slices"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/inventory"
)

const (
	keptRun = "2026-01-02T00-00Z"
	goneRun = "2026-01-01T00-00Z"
)

func listed(src, name, run string) inventory.Inventory {
	return inventory.Inventory{SourceBucket: src, Name: name, Run: run, ManifestKey: "k/" + run + "/manifest.json", FileFormat: "CSV"}
}

// catalogHolding is a catalog with one loaded run.
func catalogHolding(t *testing.T, id inventory.ID) *inventory.Catalog {
	t.Helper()
	mgr := inventory.NewCatalog(nil)
	t.Cleanup(func() { _ = mgr.Close() })
	if err := mgr.Hydrate(t.Context(), inventory.Info{ID: id, Name: "n", State: inventory.StateLoaded}, buildKeysIndexDir(t, "a/x")); err != nil {
		t.Fatal(err)
	}

	return mgr
}

func runsOf(t *testing.T, d *inventory.Discovery) (map[inventory.ID]inventory.MergedInventory, inventory.Listing) {
	t.Helper()
	views, listing, err := d.Snapshot(t.Context())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	out := map[inventory.ID]inventory.MergedInventory{}
	for i := range views {
		out[views[i].CompositeID()] = views[i]
	}

	return out, listing
}

// A loaded run S3 no longer lists keeps its disk and answers queries, so
// it must stay listed, marked, until it is unloaded.
func TestDiscovery_KeepsLoadedRunsGoneFromS3(t *testing.T) {
	id := inventory.ID("src/inv/" + goneRun)
	mgr := catalogHolding(t, id)
	d := inventory.NewDiscovery(mgr, inventory.WithBackend(&fakeDiscoverer{listResp: []inventory.Inventory{listed("src", "inv", keptRun)}}, &fakeBuilder{}))

	runs, _ := runsOf(t, d)
	if got, ok := runs[id]; !ok || !got.Gone || !got.State.IsLoaded() {
		t.Fatalf("run gone from S3 = %+v (listed %v), want it loaded and marked gone", got, ok)
	}
	if runs["src/inv/"+keptRun].Gone {
		t.Error("a listed run is marked gone")
	}
	if err := mgr.Unload(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if runs, _ = runsOf(t, d); len(runs) != 1 {
		t.Errorf("after unloading, runs = %v, want only the listed one", runs)
	}
	views, listing, err := d.Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	past := d.Past(views, listing)
	if len(past) != 1 || past[0].CompositeID() != id || !past[0].Gone || past[0].Totals == nil || past[0].Totals.ObjectCount != 1 {
		t.Errorf("past runs = %+v, want the unloaded one with its totals", past)
	}
}

// With the first listing failed, restored runs are still listed, not
// called gone, and the failure is reported.
func TestDiscovery_ColdStartFailureListsLoadedRuns(t *testing.T) {
	id := inventory.ID("src/inv/" + goneRun)
	disc := &fakeDiscoverer{listErr: errFakeS3Throttled}
	mgr := catalogHolding(t, id)
	d := inventory.NewDiscovery(mgr, inventory.WithBackend(disc, &fakeBuilder{}))

	runs, listing := runsOf(t, d)
	if got, ok := runs[id]; !ok || got.Gone {
		t.Errorf("restored run = %+v (listed %v), want it listed and not called gone", got, ok)
	}
	if err := mgr.Unload(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if past := d.Past(nil, listing); len(past) != 1 || past[0].Gone {
		t.Errorf("past runs = %+v, want the unloaded one, not called gone", past)
	}
	if listing.Err == nil || !listing.At.IsZero() {
		t.Errorf("listing = %+v, want the failure and no good listing", listing)
	}
	// Later page views read the failure instead of listing again.
	runsOf(t, d)
	if n := disc.listCalls.Load(); n != 1 {
		t.Errorf("listCalls = %d, want 1", n)
	}
}

// A configuration or source that fails to list keeps the runs the last
// good listing had, and its loaded runs aren't called gone.
func TestDiscovery_PartialListingKeepsKnownRuns(t *testing.T) {
	for name, failed := range map[string]inventory.Inventory{
		"configuration": {SourceBucket: "src", Name: "inv", Error: "failed to describe inventory"},
		"source":        {SourceBucket: "src", Error: "failed to list inventories under source bucket"},
	} {
		t.Run(name, func(t *testing.T) {
			id := inventory.ID("src/inv/" + goneRun)
			disc := &fakeDiscoverer{listResp: []inventory.Inventory{listed("src", "inv", keptRun)}}
			mgr := catalogHolding(t, id)
			d := inventory.NewDiscovery(mgr, inventory.WithBackend(disc, &fakeBuilder{}))
			runsOf(t, d)
			disc.listResp = []inventory.Inventory{failed}
			for range 2 {
				if err := d.Refresh(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			runs, _ := runsOf(t, d)
			if got := runs[failed.CompositeID()]; got.Inventory.Error == "" {
				t.Error("the listing failure is lost")
			}
			if _, ok := runs["src/inv/"+keptRun]; !ok {
				t.Error("a run of the last good listing vanished")
			}
			if runs[id].Gone {
				t.Error("a loaded run is called gone although its listing failed")
			}
			if err := mgr.Unload(t.Context(), id); err != nil {
				t.Fatal(err)
			}
			views, listing, err := d.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if past := d.Past(views, listing); len(past) != 1 || past[0].Gone {
				t.Errorf("past runs = %+v, want the unloaded one, not called gone", past)
			}
		})
	}
}

// Every listing that changes what is shown is announced, by the
// configuration that changed when only its runs did, and an unchanged
// one isn't.
func TestDiscovery_AnnouncesChangedListings(t *testing.T) {
	a1, a2 := listed("src", "a", goneRun), listed("src", "a", keptRun)
	b1 := listed("src", "b", goneRun)
	unreadable := a1
	unreadable.Error = "failed to read manifest"
	disc := &fakeDiscoverer{}
	var got [][]string
	mgr := inventory.NewCatalog(nil)
	d := inventory.NewDiscovery(mgr, inventory.WithBackend(disc, &fakeBuilder{}), inventory.WithOnListing(func(c []string) { got = append(got, c) }))
	steps := []struct {
		name string
		resp []inventory.Inventory
		err  error
		want []string // nil: not announced
	}{
		{"first", []inventory.Inventory{a1, b1}, nil, []string{""}},
		{"same", []inventory.Inventory{a1, b1}, nil, nil},
		{"new run", []inventory.Inventory{a2, a1, b1}, nil, []string{"src/a"}},
		{"unreadable manifest", []inventory.Inventory{a2, unreadable, b1}, nil, []string{"src/a"}},
		{"failure", nil, errFakeS3Throttled, []string{""}},
		{"failure again", nil, errFakeS3Throttled, nil},
		{"recovered", []inventory.Inventory{a2, unreadable, b1}, nil, []string{""}},
		{"configuration gone", []inventory.Inventory{a2, unreadable}, nil, []string{""}},
	}
	for _, step := range steps {
		got = nil
		disc.listResp, disc.listErr = step.resp, step.err
		_ = d.Refresh(t.Context())
		switch {
		case step.want == nil && len(got) != 0:
			t.Errorf("%s: announced %v, want nothing", step.name, got)
		case step.want != nil && (len(got) != 1 || !slices.Equal(got[0], step.want)):
			t.Errorf("%s: announced %v, want %v", step.name, got, step.want)
		}
	}
}
