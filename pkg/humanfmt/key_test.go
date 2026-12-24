package humanfmt_test

import (
	"testing"

	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
	"github.com/google/go-cmp/cmp"
)

func TestKeyParts(t *testing.T) {
	plain := func(s string) humanfmt.KeyPart { return humanfmt.KeyPart{Text: s} }
	esc := func(s string) humanfmt.KeyPart { return humanfmt.KeyPart{Text: s, Escaped: true} }
	tests := []struct {
		name, key string
		want      []humanfmt.KeyPart
	}{
		{"empty", "", nil},
		{"plain, spaces kept", " a  b/é日本/", []humanfmt.KeyPart{plain(" a  b/é日本/")}},
		{"a literal backslash is text", `a\nb`, []humanfmt.KeyPart{plain(`a\nb`)}},
		{"control characters", "a\nb\x00\x7f", []humanfmt.KeyPart{plain("a"), esc(`\n`), plain("b"), esc(`\x00`), esc(`\x7f`)}},
		{"C1 control", "\u0085", []humanfmt.KeyPart{esc(`\u0085`)}},
		{"invalid UTF-8", "a\xffb", []humanfmt.KeyPart{plain("a"), esc(`\xff`), plain("b")}},
		{"a real U+FFFD is text", "\ufffd", []humanfmt.KeyPart{plain("\ufffd")}},
		{"bidi override", "exe\u202egpj", []humanfmt.KeyPart{plain("exe"), esc(`\u202e`), plain("gpj")}},
		{"zero-width space and line separator", "a\u200b\u2028", []humanfmt.KeyPart{plain("a"), esc(`\u200b`), esc(`\u2028`)}},
		{"emoji joined with ZWJ", "👩\u200d💻", []humanfmt.KeyPart{plain("👩\u200d💻")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if diff := cmp.Diff(tc.want, humanfmt.KeyParts(tc.key)); diff != "" {
				t.Errorf("KeyParts(%q) (-want +got):\n%s", tc.key, diff)
			}
		})
	}
}

func FuzzEscapeKeyRoundTrips(f *testing.F) {
	for _, s := range []string{"", "a/b", `a\b`, "a\nb\\n", "\xff\xfe", "\u202e\U000e0001", "\"'"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, key string) {
		text, escaped := humanfmt.EscapeKey(key)
		if !escaped {
			if text != key {
				t.Fatalf("EscapeKey(%q) = %q, not escaped", key, text)
			}

			return
		}
		if got := humanfmt.UnescapeKey(text); got != key {
			t.Fatalf("EscapeKey(%q) = %q, which reads back as %q", key, text, got)
		}
		if again, still := humanfmt.EscapeKey(text); still {
			t.Fatalf("EscapeKey(%q) = %q still needs escaping: %q", key, text, again)
		}
	})
}

func TestUnescapeKey_KeepsWhatIsNoEscape(t *testing.T) {
	for in, want := range map[string]string{`a\`: `a\`, `a\q`: `a\q`, `C:\dir\\x`: `C:\dir\x`, `\'`: `\'`} {
		if got := humanfmt.UnescapeKey(in); got != want {
			t.Errorf("UnescapeKey(%q) = %q, want %q", in, got, want)
		}
	}
}
