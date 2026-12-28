// Package blocklist decides which torrents must not be stored, by name.
package blocklist

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"unicode"

	"golang.org/x/text/unicode/norm"

	"dhtective/internal/metadata"
)

// List is a set of blocked words, phrases and patterns. The zero value blocks
// nothing.
type List struct {
	phrases  []string // folded, with a space at both ends
	patterns []*regexp.Regexp
}

// Load reads a blocklist file.
func Load(path string) (*List, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return Parse(f)
}

// Parse reads one entry per line. Blank lines and lines starting with # are
// ignored. An entry is either a word or phrase, or a /regular expression/.
func Parse(r io.Reader) (*List, error) {
	l := &List{}
	lines := bufio.NewScanner(r)
	for n := 1; lines.Scan(); n++ {
		line := strings.TrimSpace(strings.TrimPrefix(lines.Text(), "\uFEFF"))
		if line == "" || line[0] == '#' {
			continue
		}
		if len(line) > 1 && line[0] == '/' && line[len(line)-1] == '/' {
			expr := line[1 : len(line)-1]
			// Go's regular expressions run in linear time, so a hostile
			// name can't make one hang.
			re, err := regexp.Compile("(?i)" + expr)
			if err != nil {
				return nil, fmt.Errorf("line %d: %w", n, err)
			}
			if re.MatchString("") {
				return nil, fmt.Errorf("line %d: the pattern matches everything", n)
			}
			l.patterns = append(l.patterns, re)
			continue
		}
		phrase := fold(line)
		if strings.TrimSpace(phrase) == "" {
			return nil, fmt.Errorf("line %d: no letters or digits in %q", n, line)
		}
		l.phrases = append(l.phrases, phrase)
	}
	return l, lines.Err()
}

// Len returns the number of entries.
func (l *List) Len() int { return len(l.phrases) + len(l.patterns) }

// Blocks reports whether the torrent's name or any of its file names match.
func (l *List) Blocks(info *metadata.Info) bool {
	if l.Len() == 0 {
		return false
	}
	if l.matches(info.Name) {
		return true
	}
	for _, f := range info.Files {
		if l.matches(f.Path) {
			return true
		}
	}
	return false
}

func (l *List) matches(name string) bool {
	folded := fold(name)
	for _, p := range l.phrases {
		if strings.Contains(folded, p) {
			return true
		}
	}
	for _, re := range l.patterns {
		if re.MatchString(name) || re.MatchString(folded) {
			return true
		}
	}
	return false
}

// unspaced lists scripts that are written without spaces between words, or, for
// Hangul, with endings attached to them. Each of their characters counts as a
// word, so that entries match anywhere in a run of text.
var unspaced = []*unicode.RangeTable{
	unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul,
	unicode.Thai, unicode.Lao, unicode.Khmer, unicode.Myanmar,
}

// fold reduces text to lower-case words with single spaces between and around
// them. Accents, look-alike forms such as full-width letters, and invisible
// characters are removed, so they can't be used to avoid a match.
func fold(s string) string {
	// The norm package can skip a character that follows an invalid byte.
	s = strings.ToValidUTF8(s, " ")
	s = strings.Map(func(r rune) rune {
		if unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Cf, r) {
			return -1
		}
		return unicode.ToLower(r)
	}, norm.NFKD.String(s))

	var b strings.Builder
	b.WriteByte(' ')
	space := true
	separate := func() {
		if !space {
			b.WriteByte(' ')
			space = true
		}
	}
	for _, r := range norm.NFC.String(s) { // puts Hangul syllables back together
		switch {
		case unicode.In(r, unspaced...):
			separate()
			b.WriteRune(r)
			b.WriteByte(' ')
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			b.WriteRune(r)
			space = false
		default:
			separate()
		}
	}
	separate()
	return b.String()
}
