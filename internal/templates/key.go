package templates

import (
	"html/template"
	"strings"

	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
)

// KeyHTML shows part of an S3 key exactly: its spaces kept, its text
// direction kept from what surrounds it, and every character that can't
// be shown as itself written as a highlighted escape. A key's empty part
// is labelled.
func KeyHTML(key string) template.HTML {
	if key == "" {
		return `<span class="italic font-sans">(empty name)</span>`
	}
	var b strings.Builder
	b.WriteString(`<bdi class="whitespace-pre-wrap">`)
	for _, p := range humanfmt.KeyParts(key) {
		if p.Escaped {
			b.WriteString(`<span class="rounded bg-amber-100 dark:bg-amber-900/60 text-amber-900 dark:text-amber-200" title="A character that can't be shown as itself">` + p.Text + `</span>`)
		} else {
			b.WriteString(template.HTMLEscapeString(p.Text))
		}
	}
	b.WriteString(`</bdi>`)

	return template.HTML(b.String()) //nolint:gosec // escapes hold no markup, the rest is escaped above
}
