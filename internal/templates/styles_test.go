package templates_test

import (
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/templates"
)

// TestClasses_HaveRules: every class a template writes has a rule in the
// compiled stylesheet, which holds only what was compiled into it.
func TestClasses_HaveRules(t *testing.T) {
	css := string(templates.TailwindCSS())
	files, err := filepath.Glob("templates/*.html")
	if err != nil {
		t.Fatal(err)
	}
	partials, err := filepath.Glob("templates/partials/*.html")
	if err != nil {
		t.Fatal(err)
	}
	attr := regexp.MustCompile(`class="([^"]*)"`)
	action := regexp.MustCompile(`\{\{[^}]*\}\}`)
	seen := map[string]bool{}
	for _, f := range append(files, append(partials, "key.go")...) {
		for _, m := range attr.FindAllStringSubmatch(readFile(t, f), -1) {
			for class := range strings.FieldsSeq(action.ReplaceAllString(m[1], " ")) {
				seen[class] = true
				if !cssHasClass(css, class) {
					t.Errorf("%s: class %q has no rule; run make css", f, class)
				}
			}
		}
	}
	if len(seen) < 20 {
		t.Errorf("found only %d classes", len(seen))
	}
}

// cssHasClass reports whether css has a selector for class.
func cssHasClass(css, class string) bool {
	name := strings.NewReplacer(":", `\:`, "/", `\/`, "[", `\[`, "]", `\]`).Replace(class)

	return regexp.MustCompile(`\.` + regexp.QuoteMeta(name) + `([^a-zA-Z0-9_-]|$)`).MatchString(css)
}
