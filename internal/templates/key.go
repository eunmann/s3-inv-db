package templates

import (
	"html/template"
	"strings"

	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
)

// KeyHTML shows part of an S3 key exactly: its spaces kept, its text
// direction kept from what surrounds it, and every character that can't
// be shown as itself written as a highlighted escape. A key's empty part
// is labelled. A line may break after each slash.
func KeyHTML(key string) template.HTML {
	if key == "" {
		return `<span class="italic">(empty name)</span>`
	}
	var b strings.Builder
	b.WriteString(`<bdi class="key">`)
	for _, p := range humanfmt.KeyParts(key) {
		if p.Escaped {
			b.WriteString(`<span class="esc" title="A character that can't be shown as itself">` + p.Text + `</span>`)
		} else {
			b.WriteString(strings.ReplaceAll(template.HTMLEscapeString(p.Text), "/", "/<wbr>"))
		}
	}
	b.WriteString(`</bdi>`)

	return template.HTML(b.String()) //nolint:gosec // escapes hold no markup, the rest is escaped above
}
