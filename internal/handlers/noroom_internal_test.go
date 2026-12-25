package handlers

import (
	"testing"

	"github.com/eunmann/s3-inv-db/internal/inventory"
)

func TestNoRoom(t *testing.T) {
	const mib = 1 << 20
	for want, fit := range map[string]inventory.LoadFit{
		"": {Fits: true},
		"Not enough index disk: needs about 2.00 MiB, 1.00 MiB free.":                                                       {NeedBytes: 2 * mib, FreeBytes: mib},
		"Not enough disk to build it beside the runs it replaces: needs about 2.00 MiB, 1.00 MiB free. Unload a run first.": {NeedBytes: 2 * mib, FreeBytes: mib, VolumeShort: true},
	} {
		if got := noRoom(fit); got != want {
			t.Errorf("noRoom(%+v) = %q, want %q", fit, got, want)
		}
	}
}
