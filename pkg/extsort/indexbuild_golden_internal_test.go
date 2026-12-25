package extsort

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/eunmann/s3-inv-db/pkg/tiers"
)

// The index files are a pure function of the rows added: a change to how
// the builder carries rows to its writers must not change one byte.
// These digests were taken at format version 17; a test failing here means the change altered the
// on-disk format, which takes a Version bump.

// goldenVersioned are two classes and their noncurrent versions.
var goldenVersioned = []tiers.ID{
	tiers.Standard, tiers.GlacierIR, tiers.Noncurrent(tiers.Standard), tiers.Noncurrent(tiers.GlacierIR),
}

// goldenTierRows is a root and its tree of rows, in key order, each with
// data in each of the given tiers with probability p: rows with no tier,
// one or many, counts and bytes of every width, empty objects and,
// rarely, bytes without a count.
func goldenTierRows(ids []tiers.ID, p float64, seed uint64) []*PrefixRow {
	r := rand.New(rand.NewPCG(seed, uint64(len(ids))))
	fill := func(row *PrefixRow, p float64) *PrefixRow {
		for _, id := range ids {
			if r.Float64() >= p {
				continue
			}
			c, b := 1+r.Uint64N(1<<(1+r.UintN(30))), r.Uint64N(1<<(1+r.UintN(50)))
			switch r.IntN(20) {
			case 0:
				b = 0
			case 1:
				c = 0
				b++
			}
			addTierStats(row, id, c, b)
		}

		return row
	}
	rows := []*PrefixRow{fill(&PrefixRow{}, 1)}
	for i := range 50 {
		parent := fmt.Sprintf("d%03d/", i)
		rows = append(rows, fill(&PrefixRow{Prefix: parent, Depth: 1}, p))
		for j := range i * 37 % 98 {
			rows = append(rows, fill(&PrefixRow{Prefix: fmt.Sprintf("%sc%03d/", parent, j), Depth: 2}, p))
		}
	}

	return rows
}

// indexFiles lists every file under dir but the manifest (it holds the
// build time) with its SHA-256, in path order.
func indexFiles(t *testing.T, dir string) []string {
	t.Helper()
	root := os.DirFS(dir)
	var lines []string
	err := fs.WalkDir(root, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || d.Name() == format.ManifestFile {
			return err
		}
		data, err := fs.ReadFile(root, path)
		if err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}
		sum := sha256.Sum256(data)
		lines = append(lines, path+" "+hex.EncodeToString(sum[:]))

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(lines)

	return lines
}

func TestIndexFilesMatchGolden(t *testing.T) {
	three := []tiers.ID{tiers.GlacierIR, tiers.ExpressOneZone, tiers.Snow}
	cases := []struct {
		name string
		// declared is the present-tier set, every tier when nil.
		declared []tiers.ID
		ids      []tiers.ID
		p        float64
		// files are the tier files the layout the plan picks writes.
		files  []string
		digest string
	}{
		{
			name: "tiers=all/multi", ids: tiers.AllTierIDs(), p: 0.08,
			files:  []string{format.TierMultiFile, format.TierMultiMaskFile, format.TierMultiOffsetsFile, format.TierMultiRowsFile},
			digest: "73df2b76ec75acedd6cc91fd42b69fc6ef32fe59f5b706cd48abb680ff5031ed",
		},
		{
			name: "tiers=all/dense", ids: tiers.AllTierIDs(), p: 0.98,
			files:  []string{format.TierDenseFile},
			digest: "d5a099c53d47cc157b3dc69a1137e21bb02692e3c43726b09814169cd80a8f4a",
		},
		{
			name: "tiers=3/multi", declared: three, ids: three, p: 0.15,
			files:  []string{format.TierMultiFile, format.TierMultiOffsetsFile, format.TierMultiRowsFile},
			digest: "038471c01fbeb497d7e3080622cbe34ed84ffd9755d62e544ec3df94463a5406",
		},
		{
			name: "tiers=3/dense", declared: three, ids: three, p: 0.95,
			files:  []string{format.TierDenseFile},
			digest: "22d4308ff7da0caafc6dfda70f5da2dfbd7b8b0c45b51d70c81f3087d26f7d76",
		},
		{
			name: "tiers=1", declared: []tiers.ID{tiers.Outposts}, ids: []tiers.ID{tiers.Outposts}, p: 0.7,
			digest: "b0507befa9ff8e57a30d7891921ef94e62cee8b5ddb659f725b31593bc9d52ad",
		},
		{
			name: "noncurrent/multi", declared: goldenVersioned, ids: goldenVersioned, p: 0.15,
			files:  []string{format.TierMultiFile, format.TierMultiOffsetsFile, format.TierMultiRowsFile},
			digest: "36d3e5ab2daef0f3cc7c54df743f4f88f98362041f3f1f66dc10230dacc91e68",
		},
		{
			name: "noncurrent/dense", declared: goldenVersioned, ids: goldenVersioned, p: 0.95,
			files:  []string{format.TierDenseFile},
			digest: "1106228725bbc0bb36b8487ac84dc06ea9d9e061329cc8043fa9bc3422893760",
		},
	}
	// The rows replay on one goroutine, and in chunks of 64 rows on four.
	replays := []struct {
		name      string
		markEvery uint64
		workers   int
	}{{"sequential", spoolMarkRows, 1}, {"chunks", 64, 4}}
	for i, tc := range cases {
		for _, replay := range replays {
			t.Run(tc.name+"/"+replay.name, func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), "index")
				b, err := NewIndexBuilder(dir, t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				b.spool.markEvery, b.replayWorkers = replay.markEvery, replay.workers
				if tc.declared != nil {
					if err := b.SetPresentTiers(tc.declared); err != nil {
						t.Fatal(err)
					}
				}
				for _, row := range goldenTierRows(tc.ids, tc.p, uint64(i)) {
					if err := b.Add(row); err != nil {
						t.Fatalf("Add(%q): %v", row.Prefix, err)
					}
				}
				if err := b.Finalize(); err != nil {
					t.Fatal(err)
				}
				entries, err := os.ReadDir(filepath.Join(dir, format.TierStatsDir))
				if err != nil && !os.IsNotExist(err) {
					t.Fatal(err)
				}
				files := make([]string, 0, len(entries))
				for _, e := range entries {
					files = append(files, e.Name())
				}
				slices.Sort(tc.files)
				if !slices.Equal(files, tc.files) {
					t.Fatalf("tier files %q, want %q", files, tc.files)
				}
				lines := strings.Join(indexFiles(t, dir), "\n")
				sum := sha256.Sum256([]byte(lines))
				if got := hex.EncodeToString(sum[:]); got != tc.digest {
					t.Errorf("index digest %s, want %s; files:\n%s", got, tc.digest, lines)
				}
			})
		}
	}
}
