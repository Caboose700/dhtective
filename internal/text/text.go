// Package text helps to match words in scripts written without spaces.
package text

import (
	"strings"
	"unicode"
)

// unspaced lists scripts that are written without spaces between words, or, for
// Hangul, with endings attached to them.
var unspaced = []*unicode.RangeTable{
	unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul,
	unicode.Thai, unicode.Lao, unicode.Khmer, unicode.Myanmar,
}

// Unspaced reports whether r belongs to such a script. Treating each of these
// characters as a word lets a search match anywhere in a run of text.
func Unspaced(r rune) bool { return unicode.In(r, unspaced...) }

// Separate puts spaces around every Unspaced character.
func Separate(s string) string {
	if !strings.ContainsFunc(s, Unspaced) {
		return s
	}
	var b strings.Builder
	for _, r := range s {
		if Unspaced(r) {
			b.WriteByte(' ')
			b.WriteRune(r)
			b.WriteByte(' ')
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}
