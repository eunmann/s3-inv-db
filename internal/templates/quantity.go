package templates

import (
	"html/template"
	"strings"

	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/eunmann/s3-inv-db/pkg/pricing"
)

// Quantity is a number as a page shows it. Exact is the whole value when
// Short rounds it, else empty.
type Quantity struct {
	Short string
	Exact string
}

// Count is n objects, rows or prefixes.
func Count(n uint64) Quantity {
	q := Quantity{Short: humanfmt.CountUint64(n)}
	if exact := humanfmt.Grouped(n); exact != q.Short {
		q.Exact = exact
	}

	return q
}

// Bytes is a size of n bytes.
func Bytes(n uint64) Quantity {
	q := Quantity{Short: humanfmt.BytesUint64(n)}
	if n >= humanfmt.KiB {
		q.Exact = humanfmt.Grouped(n) + " bytes"
	}

	return q
}

// Cost is a cost in microdollars.
func Cost(microdollars uint64) Quantity {
	q := Quantity{Short: pricing.FormatCost(microdollars)}
	if strings.HasPrefix(q.Short, "<") || !strings.Contains(q.Short, ".") {
		q.Exact = pricing.FormatCostExact(microdollars)
	}

	return q
}

// Signed is q with sign before both of its forms.
func (q Quantity) Signed(sign string) Quantity {
	q.Short = sign + q.Short
	if q.Exact != "" {
		q.Exact = sign + q.Exact
	}

	return q
}

// HTML shows the short form; the exact one is its tooltip and what
// screen readers say.
func (q Quantity) HTML() template.HTML {
	short := template.HTMLEscapeString(q.Short)
	if q.Exact == "" {
		return template.HTML(short) //nolint:gosec // escaped above
	}
	exact := template.HTMLEscapeString(q.Exact)

	return template.HTML(`<span title="` + exact + `"><span aria-hidden="true">` + short + `</span><span class="sr-only">` + exact + `</span></span>`) //nolint:gosec // escaped above
}

// Plural is n with the noun that fits it: "1 run", "1,204 runs".
func Plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}

	return humanfmt.Grouped(uint64(max(n, 0))) + " " + many
}
