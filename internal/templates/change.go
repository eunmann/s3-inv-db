package templates

import (
	"html/template"
)

// Change is how a number moved between two runs.
type Change struct {
	// Moved is the signed difference; its Short is empty when unknown.
	Moved Quantity
	// By is the difference without its sign.
	By   uint64
	Sign int
	// Big marks the largest changes of a table.
	Big bool
}

// ChangeOf is the change from before to after, as format shows it.
func ChangeOf(before, after uint64, format func(uint64) Quantity) Change {
	switch {
	case after > before:
		return Change{Moved: format(after - before).Signed("+"), By: after - before, Sign: 1}
	case after < before:
		return Change{Moved: format(before - after).Signed("−"), By: before - after, Sign: -1}
	}

	return Change{Moved: Quantity{Short: "0"}}
}

const (
	growMark   = `<svg class="mark" aria-hidden="true"><use href="#mark-up"/></svg>`
	shrinkMark = `<svg class="mark" aria-hidden="true"><use href="#mark-down"/></svg>`
)

// HTML shows the change with its sign, an arrow and a colour.
func (c Change) HTML() template.HTML {
	switch {
	case c.Moved.Short == "":
		return `<span class="m">—</span>`
	case c.Sign == 0:
		return `<span class="m">0</span>`
	}
	class, mark := "c up", growMark
	if c.Sign < 0 {
		class, mark = "c down", shrinkMark
	}
	if c.Big {
		class += " big"
	}

	return template.HTML(`<span class="`+class+`">`+mark) + c.Moved.HTML() + `</span>` //nolint:gosec // constants
}
