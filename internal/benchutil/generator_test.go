package benchutil_test

import (
	"regexp"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/benchutil"
)

func TestGenerator_SeededOutputIsDeterministic(t *testing.T) {
	a := benchutil.NewGenerator(benchutil.S3RealisticConfig(20_000)).Generate()
	b := benchutil.NewGenerator(benchutil.S3RealisticConfig(20_000)).Generate()
	if len(a) != len(b) {
		t.Fatalf("lengths differ: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("object %d differs between runs with the same seed: %+v vs %+v", i, a[i], b[i])
		}
	}
}

func TestGenerator_HashDirsNamesEachDirectoryByAHash(t *testing.T) {
	const n = 20_000
	key := regexp.MustCompile(`^blobs/sha256/([0-9a-f]{2})/([0-9a-f]{64})/data$`)
	dirs := make(map[string]struct{}, n)
	for _, o := range benchutil.NewGenerator(benchutil.S3HashDirsConfig(n)).Generate() {
		m := key.FindStringSubmatch(o.Key)
		if len(m) != 3 || m[1] != m[2][:2] {
			t.Fatalf("key %q is not blobs/sha256/<ab>/<sha256>/data", o.Key)
		}
		dirs[m[2]] = struct{}{}
	}
	if len(dirs) != n {
		t.Errorf("%d objects share %d directories, want one each", n, len(dirs))
	}
}

func TestGenerator_UniqueDirsGivesEachObjectItsOwnDirectory(t *testing.T) {
	const n = 20_000
	objects := benchutil.NewGenerator(benchutil.S3UniqueDirsConfig(n)).Generate()
	dirs := make(map[string]struct{}, n)
	for _, o := range objects {
		parts := strings.Split(o.Key, "/")
		if len(parts) != 4 || parts[0] != "uploads" || !strings.HasPrefix(parts[1], "user_") {
			t.Fatalf("key %q is not uploads/user_N/<uuid>/<file>", o.Key)
		}
		dirs[strings.Join(parts[:3], "/")] = struct{}{}
	}
	if len(dirs) != n {
		t.Errorf("%d objects share %d directories, want one each", n, len(dirs))
	}
}
