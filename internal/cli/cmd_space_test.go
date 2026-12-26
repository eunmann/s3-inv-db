package cli_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/cli"
	"github.com/eunmann/s3-inv-db/pkg/extsort"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
	"github.com/google/go-cmp/cmp"
)

const gib = 1 << 30

type cliObject struct {
	key  string
	size uint64
	tier tiers.ID
}

// buildVersionedIndex is an index of a versioned bucket's objects.
func buildVersionedIndex(t *testing.T, objects ...cliObject) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "index")
	agg := extsort.NewAggregator(8, 0)
	for _, o := range objects {
		agg.AddObject(o.key, o.size, o.tier)
	}
	rows := agg.Drain()
	extsort.SortPrefixRows(rows)
	b, err := extsort.NewIndexBuilder(dir, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b.SetSource(format.Source{Bucket: "src", ScannedAt: time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), AllVersions: true, IsLatest: true, StorageClass: true})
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

func runJSON(t *testing.T, args ...string) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(captureStdout(t, func() error { return cli.Run(append(args, "--output", "json")) }), &out); err != nil {
		t.Fatal(err)
	}

	return out
}

// field walks a decoded JSON value by object key or array index.
func field(t *testing.T, v any, path ...any) any {
	t.Helper()
	for _, step := range path {
		switch s := step.(type) {
		case string:
			m, ok := v.(map[string]any)
			if !ok {
				t.Fatalf("%v: %q of a %T", path, s, v)
			}
			v = m[s]
		case int:
			l, ok := v.([]any)
			if !ok || s >= len(l) {
				t.Fatalf("%v: element %d of %v", path, s, v)
			}
			v = l[s]
		}
	}

	return v
}

func TestSpaceAndChanges(t *testing.T) {
	from := buildVersionedIndex(t, cliObject{"a/b/x", 4 * gib, tiers.Standard}, cliObject{"a/b/x", gib, tiers.Noncurrent(tiers.Standard)})
	to := buildVersionedIndex(t, cliObject{"a/b/x", 4 * gib, tiers.Standard}, cliObject{"a/c/d/y", 2 * gib, tiers.Standard})

	space := runJSON(t, "space", "--index", from)
	if p := field(t, space, "parts", 0, "prefix"); p != "a/b/" {
		t.Errorf("space lists %v first, want a/b/", p)
	}
	if b := field(t, space, "total", "total_bytes"); b != float64(5*gib) {
		t.Errorf("space total = %v, want 5 GiB", b)
	}
	changes := runJSON(t, "changes", "--from", from, "--to", to)
	for i, want := range []struct {
		prefix, status string
	}{{"a/c/d/", "added"}, {"a/b/", "changed"}} {
		if p, s := field(t, changes, "parts", i, "prefix"), field(t, changes, "parts", i, "status"); p != want.prefix || s != want.status {
			t.Errorf("change %d = %v %v, want %v", i, s, p, want)
		}
	}

	unpriced := buildVersionedIndex(t, cliObject{"a/b/x", gib, tiers.Outposts}, cliObject{"a/b/y", gib, tiers.Standard})
	for name, out := range map[string]any{
		"space":   runJSON(t, "space", "--index", unpriced),
		"changes": runJSON(t, "changes", "--from", unpriced, "--to", to),
	} {
		if got := field(t, out, "unpriced_tiers", 0); got != "OUTPOSTS" {
			t.Errorf("%s: unpriced_tiers starts with %v, want OUTPOSTS", name, got)
		}
	}

	for name, tc := range map[string]struct {
		args []string
		want []string
	}{
		"unpriced space":   {[]string{"space", "--index", unpriced}, []string{"OUTPOSTS: not priced"}},
		"unpriced changes": {[]string{"changes", "--from", unpriced, "--to", to}, []string{"OUTPOSTS: not priced"}},
		"space":            {[]string{"space", "--index", from}, []string{"100.0%  a/b/: 5368709120 bytes, 2 objects, $0.12/month", "everything else: 0 bytes"}},
		"changes":          {[]string{"changes", "--from", from, "--to", to, "--limit", "1"}, []string{"[added] a/c/d/: +2147483648 bytes, +1 objects", "everything else: -1073741824 bytes", "total: +1073741824 bytes"}},
		"query":            {[]string{"query", "--index", from, "--prefix", "a/", "--estimate-cost"}, []string{"Noncurrent versions among them: 1 objects, 1073741824 bytes, $0.03/month"}},
		"stats":            {[]string{"stats", "--index", from}, []string{"bucket src, scanned 2026-10-01 00:00 UTC", "all versions, noncurrent ones told apart"}},
	} {
		got := string(captureStdout(t, func() error { return cli.Run(tc.args) }))
		for _, want := range tc.want {
			if !strings.Contains(got, want) {
				t.Errorf("%s lacks %q:\n%s", name, want, got)
			}
		}
	}
}

// A prefix cut short names what it may be the start of.
func TestUnknownPrefix_NamesMatches(t *testing.T) {
	objs := make([]cliObject, 0, 13)
	for i := range 12 {
		objs = append(objs, cliObject{fmt.Sprintf("data/raw%02d/x", i), 1, tiers.Standard})
	}
	dir := buildVersionedIndex(t, append(objs, cliObject{"tmp/x", 1, tiers.Standard})...)
	older := buildVersionedIndex(t, cliObject{"gone/deep/x", 1, tiers.Standard})
	for _, tc := range []struct {
		want string
		args []string
	}{
		{"prefix not found: tm; it may be tmp/", []string{"query", "--index", dir, "--prefix", "tm"}},
		{"prefix not found: data/raw0/; it may be data/raw00/, data/raw01/, data/raw02/, data/raw03/, data/raw04/, data/raw05/, data/raw06/, data/raw07/, data/raw08/, data/raw09/", []string{"space", "--index", dir, "--prefix", "data/raw0/"}},
		{"data/raw09/ or one of 2 more", []string{"browse", "--index", dir, "--prefix", "data/raw"}},
		{"prefix not found: gone/d; it may be gone/deep/", []string{"changes", "--from", older, "--to", dir, "--prefix", "gone/d"}},
		{"prefix not found: gone/d; it may be gone/deep/", []string{"compare", "--from", older, "--to", dir, "--prefix", "gone/d"}},
		{"prefix not found: zz", []string{"top", "--index", dir, "--parent", "zz"}},
	} {
		err := cli.Run(tc.args)
		if !errors.Is(err, cli.ErrPrefixNotFound) || !strings.HasSuffix(err.Error(), tc.want) {
			t.Errorf("%v: %v, want …%s", tc.args, err, tc.want)
		}
	}
}

func TestSpaceAndChanges_Errors(t *testing.T) {
	dir := buildVersionedIndex(t, cliObject{"a/x", 1, tiers.Standard})
	for name, tc := range map[string]struct {
		args []string
		want error
	}{
		"space without an index":  {[]string{"space"}, cli.ErrIndexRequired},
		"changes without from":    {[]string{"changes"}, cli.ErrFromIndexRequired},
		"changes without to":      {[]string{"changes", "--from", dir}, cli.ErrToIndexRequired},
		"space of no prefix":      {[]string{"space", "--index", dir, "--prefix", "z/"}, cli.ErrPrefixNotFound},
		"changes of no prefix":    {[]string{"changes", "--from", dir, "--to", dir, "--prefix", "z/"}, cli.ErrPrefixNotFound},
		"space with a bad output": {[]string{"space", "--index", dir, "--output", "xml"}, cli.ErrBadOutputFormat},
	} {
		if err := cli.Run(tc.args); !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", name, err, tc.want)
		}
	}
}

// Each storage class in the query's JSON carries its name.
func TestQueryJSON_NamesClasses(t *testing.T) {
	dir := buildVersionedIndex(t,
		cliObject{"a/x", 5, tiers.Standard},
		cliObject{"a/y", 7, tiers.GlacierFR},
		cliObject{"a/y", 2, tiers.Noncurrent(tiers.GlacierFR)})
	got := field(t, runJSON(t, "query", "--index", dir, "--prefix", "a/", "--show-tiers"), "tier_breakdown")
	want := []any{
		map[string]any{"TierName": "STANDARD", "TierID": 0.0, "ObjectCount": 1.0, "Bytes": 5.0, "NoncurrentCount": 0.0, "NoncurrentBytes": 0.0},
		map[string]any{"TierName": "GLACIER", "TierID": 4.0, "ObjectCount": 2.0, "Bytes": 9.0, "NoncurrentCount": 1.0, "NoncurrentBytes": 2.0},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("tier_breakdown (-want +got):\n%s", diff)
	}
}
