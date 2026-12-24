package templates_test

import (
	"math"
	"testing"

	"github.com/eunmann/s3-inv-db/internal/templates"
)

// TestQuantity_ExactWhenShortened: every number shown rounded carries
// its whole value; one shown whole carries nothing.
func TestQuantity_ExactWhenShortened(t *testing.T) {
	for _, tc := range []struct {
		got          templates.Quantity
		short, exact string
	}{
		{templates.Count(999), "999", ""},
		{templates.Count(1_234_567), "1.2M", "1,234,567"},
		{templates.Bytes(1023), "1023 B", ""},
		{templates.Bytes(1536), "1.50 KiB", "1,536 bytes"},
		{templates.Cost(0), "$0.00", ""},
		{templates.Cost(4_300), "<$0.01", "$0.0043"},
		{templates.Cost(3_012_340_000), "$3,012.34", ""},
		{templates.Cost(12_345_670_000), "$12,346", "$12,345.67"},
		{templates.Count(1_500_000).Signed("−"), "−1.5M", "−1,500,000"},
		{templates.Count(5).Signed("+"), "+5", ""},
		{templates.Bytes(math.MaxUint64), "16.00 EiB", "18,446,744,073,709,551,615 bytes"},
	} {
		if tc.got.Short != tc.short || tc.got.Exact != tc.exact {
			t.Errorf("got %q (%q), want %q (%q)", tc.got.Short, tc.got.Exact, tc.short, tc.exact)
		}
	}
	if got := (templates.Quantity{Short: "<$0.01", Exact: "$0.0043"}).HTML(); got != `<span title="$0.0043"><span aria-hidden="true">&lt;$0.01</span><span class="sr-only">$0.0043</span></span>` {
		t.Errorf("HTML = %s", got)
	}
}

func TestPlural(t *testing.T) {
	for n, want := range map[int]string{0: "0 runs", 1: "1 run", 2: "2 runs", 1204: "1,204 runs"} {
		if got := templates.Plural(n, "run", "runs"); got != want {
			t.Errorf("Plural(%d) = %q, want %q", n, got, want)
		}
	}
}

func TestKeyHTML(t *testing.T) {
	const mark = `<span class="rounded bg-amber-100 dark:bg-amber-900/60 text-amber-900 dark:text-amber-200" title="A character that can't be shown as itself">`
	for key, want := range map[string]string{
		"a  b": `<bdi class="whitespace-pre-wrap">a  b</bdi>`,
		"<b>&": `<bdi class="whitespace-pre-wrap">&lt;b&gt;&amp;</bdi>`,
		"x\n":  `<bdi class="whitespace-pre-wrap">x` + mark + `\n</span></bdi>`,
		"\xff": `<bdi class="whitespace-pre-wrap">` + mark + `\xff</span></bdi>`,
		"":     `<span class="italic font-sans">(empty name)</span>`,
	} {
		if got := string(templates.KeyHTML(key)); got != want {
			t.Errorf("KeyHTML(%q)\n got %s\nwant %s", key, got, want)
		}
	}
}
