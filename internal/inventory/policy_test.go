package inventory_test

import (
	"testing"

	"github.com/eunmann/s3-inv-db/internal/inventory"
)

func TestPolicies_For(t *testing.T) {
	p := inventory.Policies{
		Default:  inventory.Policy{AutoLoad: true, Keep: 3},
		ByConfig: map[string]inventory.Policy{"src/off": {Keep: 5}, "src/on": {AutoLoad: true}},
	}
	for id, want := range map[string]inventory.Policy{
		"src/off":   {Keep: 5},
		"src/on":    {AutoLoad: true, Keep: 3},
		"src/other": {AutoLoad: true, Keep: 3},
	} {
		if got := p.For(id); got != want {
			t.Errorf("For(%s) = %+v, want %+v", id, got, want)
		}
	}
	if got := (inventory.Policies{}).For("src/inv"); got != (inventory.Policy{Keep: inventory.DefaultRetention}) {
		t.Errorf("zero Policies: %+v, want auto-load off and the default retention", got)
	}
}
