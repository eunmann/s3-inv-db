package humanfmt

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// KeyPart is a run of an S3 key's text: as it is, or one character that
// can't be shown as itself, written as an escape (\n, \x00, \u202e).
type KeyPart struct {
	Text    string
	Escaped bool
}

// KeyParts splits key into the parts to show. Control characters,
// invalid UTF-8 and invisible format characters (which reorder or hide
// the text around them) are escaped; the joiners emoji and some scripts
// need are not.
func KeyParts(key string) []KeyPart {
	var parts []KeyPart
	start := 0
	for i := 0; i < len(key); {
		r, size := utf8.DecodeRuneInString(key[i:])
		esc := keyEscape(r, key[i:i+size])
		if esc == "" {
			i += size

			continue
		}
		if start < i {
			parts = append(parts, KeyPart{Text: key[start:i]})
		}
		parts = append(parts, KeyPart{Text: esc, Escaped: true})
		i += size
		start = i
	}
	if start < len(key) {
		parts = append(parts, KeyPart{Text: key[start:]})
	}

	return parts
}

// keyEscape is how r, decoded from raw, is written; "" as itself.
func keyEscape(r rune, raw string) string {
	const zwnj, zwj = '\u200c', '\u200d'
	switch {
	case r == '\n':
		return `\n`
	case r == '\r':
		return `\r`
	case r == '\t':
		return `\t`
	case r == utf8.RuneError && len(raw) == 1, r < utf8.RuneSelf && unicode.IsControl(r):
		return fmt.Sprintf(`\x%02x`, raw[0])
	case r == zwnj, r == zwj:
		return ""
	case unicode.IsControl(r), unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp):
		if r > math.MaxUint16 {
			return fmt.Sprintf(`\U%08x`, r)
		}

		return fmt.Sprintf(`\u%04x`, r)
	}

	return ""
}

// EscapeKey writes key so that a one-line text box holds it exactly:
// with every character KeyParts escapes, and every backslash, as an
// escape. It returns key and false when nothing needs one.
func EscapeKey(key string) (string, bool) {
	parts := KeyParts(key)
	escaped := false
	var b strings.Builder
	for _, p := range parts {
		if p.Escaped {
			escaped = true
			b.WriteString(p.Text)
		} else {
			b.WriteString(strings.ReplaceAll(p.Text, `\`, `\\`))
		}
	}
	if !escaped {
		return key, false
	}

	return b.String(), true
}

// UnescapeKey reverses EscapeKey. A backslash that starts no escape
// stands for itself.
func UnescapeKey(s string) string {
	var b strings.Builder
	for s != "" {
		if s[0] == '\\' {
			r, multibyte, tail, err := strconv.UnquoteChar(s, 0)
			if err == nil {
				if multibyte {
					b.WriteRune(r)
				} else {
					b.WriteByte(byte(r))
				}
				s = tail

				continue
			}
		}
		b.WriteByte(s[0])
		s = s[1:]
	}

	return b.String()
}
