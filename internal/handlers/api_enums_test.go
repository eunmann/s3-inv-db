package handlers_test

import (
	"testing"

	"github.com/eunmann/s3-inv-db/client"
	"github.com/eunmann/s3-inv-db/internal/inventory"
)

// TestAPIEnums_MatchTheDomain: the handlers send a run's state and a
// compare status as their domain strings, so each must be the client
// constant of the same meaning.
func TestAPIEnums_MatchTheDomain(t *testing.T) {
	for state, want := range map[inventory.State]client.RunState{
		inventory.StateNotLoaded: client.StateNotLoaded,
		inventory.StateLoading:   client.StateLoading,
		inventory.StateLoaded:    client.StateLoaded,
		inventory.StateError:     client.StateError,
	} {
		if got := client.RunState(state); got != want {
			t.Errorf("state %q is sent as %q, want %q", state, got, want)
		}
	}
	for status, want := range map[inventory.CompareStatus]client.CompareStatus{
		inventory.CompareAdded:     client.CompareAdded,
		inventory.CompareRemoved:   client.CompareRemoved,
		inventory.CompareChanged:   client.CompareChanged,
		inventory.CompareUnchanged: client.CompareUnchanged,
	} {
		if got := client.CompareStatus(status.String()); got != want {
			t.Errorf("compare status %v is sent as %q, want %q", status, got, want)
		}
	}
}
