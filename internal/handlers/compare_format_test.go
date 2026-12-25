package handlers_test

import (
	"testing"

	"github.com/eunmann/s3-inv-db/internal/handlers"
	"github.com/eunmann/s3-inv-db/internal/inventory"
)

func TestDescribeRun(t *testing.T) {
	cases := []struct {
		id              string
		wantLabel, want string
	}{
		{"src/inv/2026-05-13T03-02Z", "src/inv", ""},
		{"src/inv", "", "src/inv"},
		{"placeholder", "", "placeholder"},
	}
	for _, tc := range cases {
		t.Run(tc.id, func(t *testing.T) {
			got := handlers.DescribeRunForTest(inventory.ID(tc.id))
			if got.ConfigLabel != tc.wantLabel {
				t.Errorf("describeRun(%q) configLabel = %q, want %q", tc.id, got.ConfigLabel, tc.wantLabel)
			}
			if tc.want != "" && got.RunLabel != tc.want {
				t.Errorf("describeRun(%q) runLabel = %q, want %q", tc.id, got.RunLabel, tc.want)
			}
		})
	}
}
