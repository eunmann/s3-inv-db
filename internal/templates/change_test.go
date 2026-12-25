package templates_test

import (
	"regexp"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/templates"
)

// TestChange: a change shows its sign, an arrow and a colour, so it
// doesn't hang on the colour, and only a big one is filled.
func TestChange(t *testing.T) {
	tag := regexp.MustCompile(`<[^>]*>`)
	for _, tc := range []struct {
		change            templates.Change
		text, class, mark string
	}{
		{templates.ChangeOf(3, 10, templates.Count), "+7", `class="c up"`, "#mark-up"},
		{templates.ChangeOf(10, 3, templates.Count), "−7", `class="c down"`, "#mark-down"},
		{templates.ChangeOf(5, 5, templates.Count), "0", `class="m"`, ""},
		{templates.Change{}, "—", `class="m"`, ""},
	} {
		html := string(tc.change.HTML())
		if got := tag.ReplaceAllString(html, ""); got != tc.text {
			t.Errorf("reads %q, want %q", got, tc.text)
		}
		if !strings.Contains(html, tc.class) || strings.Contains(html, "#mark-") != (tc.mark != "") || !strings.Contains(html, tc.mark) {
			t.Errorf("%s: %s lacks %s %s", tc.text, html, tc.class, tc.mark)
		}
		if strings.Contains(html, "big") {
			t.Errorf("%s stands out", tc.text)
		}
		tc.change.Big = true
		if got := strings.Contains(string(tc.change.HTML()), " big"); got != (tc.mark != "") {
			t.Errorf("%s marked big stands out: %v", tc.text, got)
		}
	}
	if c := templates.ChangeOf(1<<40, 0, templates.Bytes); c.By != 1<<40 || c.Sign != -1 || !strings.Contains(string(c.HTML()), "1,099,511,627,776") {
		t.Errorf("%+v: %s lacks the exact number", c, c.HTML())
	}
}
