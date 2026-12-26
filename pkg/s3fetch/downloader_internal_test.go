package s3fetch

import (
	"runtime"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestMaxGETsFor(t *testing.T) {
	for procs, want := range map[int]int{1: 32, 4: 32, 8: 32, 12: 48, 16: 64, 64: 256, 128: 256} {
		if got := maxGETsFor(procs); got != want {
			t.Errorf("maxGETsFor(%d) = %d, want %d", procs, got, want)
		}
	}
}

// A container CPU quota lowers GOMAXPROCS but not NumCPU. 9 and 10 sit
// inside both clamps, so the one that isn't NumCPU tells them apart.
func TestNewDownloader_MaxGETsFollowGOMAXPROCS(t *testing.T) {
	procs := 9
	if runtime.NumCPU() == procs {
		procs = 10
	}
	prev := runtime.GOMAXPROCS(procs)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	if got, want := cap(NewDownloader(s3.New(s3.Options{}), 0).gets.slots), 4*procs; got != want {
		t.Errorf("%d GET slots with GOMAXPROCS %d, want %d", got, procs, want)
	}
	if got := cap(NewDownloader(s3.New(s3.Options{}), 3).gets.slots); got != 3 {
		t.Errorf("%d GET slots, want the 3 asked for", got)
	}
}
