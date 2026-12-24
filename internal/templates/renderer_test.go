package templates_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/templates"
)

func TestRenderer_PageNotFound(t *testing.T) {
	renderer, err := templates.New()
	if err != nil {
		t.Fatalf("failed to create renderer: %v", err)
	}
	if err := renderer.Render(&bytes.Buffer{}, "nonexistent.html", nil); err == nil {
		t.Error("expected error for nonexistent template")
	}
}

// html/template can't clone a tree that has run, so a page and a partial
// must render more than once from the tree they were parsed into.
func TestRenderer_RepeatedRenders(t *testing.T) {
	renderer, err := templates.New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for i := range 2 {
		var page, partial bytes.Buffer
		if err := renderer.Render(&page, "about.html", map[string]any{"Title": "About"}); err != nil || page.Len() == 0 {
			t.Errorf("Render call %d: %d bytes, %v", i, page.Len(), err)
		}
		note := map[string]any{"Config": "src/inv", "SelfURL": "/x", "Unloaded": true, "ShowURL": ""}
		if err := renderer.RenderPartial(&partial, "run_note.html", note); err != nil || !bytes.Contains(partial.Bytes(), []byte("/runs/src/inv")) {
			t.Errorf("RenderPartial call %d: %q, %v", i, partial.String(), err)
		}
	}
}

func TestTimestamp(t *testing.T) {
	if got := templates.Timestamp(time.Date(2025, 12, 31, 23, 5, 0, 0, time.FixedZone("x", -3600))); got != "Jan 1, 2026 00:05 UTC" {
		t.Errorf("timestamp %q", got)
	}
}
