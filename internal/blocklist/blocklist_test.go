package blocklist

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dhtective/internal/metadata"
)

func parse(t *testing.T, text string) *List {
	t.Helper()
	l, err := Parse(strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestBlocks(t *testing.T) {
	l := parse(t, "\uFEFF# comment\n\nspam\r\nBad Phrase\n/^ad[sz]\\b/\n")
	if l.Len() != 3 {
		t.Fatalf("%d entries, want 3", l.Len())
	}
	for name, want := range map[string]bool{
		"Some.SPAM.2024":      true,
		"spam":                true,
		"[spam]_x":            true,
		"spammer":             false, // whole words only
		"bad.phrase":          true,
		"BAD - _phrase_":      true,
		"bad other phrase":    false,
		"adz for you":         true,
		"no adz":              false,
		"ｓｐａｍ":                true, // full-width letters
		"spa\u0301m":          true, // accent
		"sp\u200bam":          true, // zero-width space
		"":                    false,
		"Debian 12 (netinst)": false,
	} {
		if got := l.Blocks(&metadata.Info{Name: name}); got != want {
			t.Errorf("Blocks(%q) = %v, want %v", name, got, want)
		}
	}
	info := &metadata.Info{Name: "fine", Files: []metadata.File{{Path: "ok"}, {Path: "dir/spam.txt"}}}
	if !l.Blocks(info) {
		t.Error("a blocked file name was missed")
	}
}

func TestUnspacedScripts(t *testing.T) {
	l := parse(t, "1080p\n\u5e7f\u544a\n\uad11\uace0\n")
	for name, want := range map[string]bool{
		"\u56fd\u8bed1080P.mkv":            true, // Chinese right before the word
		"\u514d\u8d39\u5e7f\u544a\u7247":   true, // a Chinese entry inside a sentence
		"\u5e7f\u4e1c\u544a":               false,
		"\ubb34\ub8cc\uad11\uace0\ub97c x": true, // a Korean entry with an ending
		"x1080p":                           false,
	} {
		if got := l.Blocks(&metadata.Info{Name: name}); got != want {
			t.Errorf("Blocks(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestEmptyBlocksNothing(t *testing.T) {
	if (&List{}).Blocks(&metadata.Info{Name: "anything"}) {
		t.Error("the empty list blocked something")
	}
}

func TestParseRejects(t *testing.T) {
	for _, text := range []string{"/(/", "/x*/", "//", "---"} {
		if _, err := Parse(strings.NewReader("ok\n" + text)); err == nil || !strings.Contains(err.Error(), "line 2") {
			t.Errorf("%q: got error %v", text, err)
		}
	}
}

func TestLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list")
	if _, err := Load(path); err == nil {
		t.Error("a missing file was accepted")
	}
	if err := os.WriteFile(path, []byte("spam\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if l, err := Load(path); err != nil || l.Len() != 1 {
		t.Errorf("got %v, %v", l, err)
	}
}

func FuzzBlocks(f *testing.F) {
	f.Add("spam\n/a+b/", "Some.Spam")
	f.Add("\u5e7f\u544a", "\u56fd\u8bed1080P \uad11\uace0")
	f.Add("0", "0000000000000000000000000\xf4\u04d6") // once dodged folding
	f.Fuzz(func(t *testing.T, list, name string) {
		l, err := Parse(strings.NewReader(list))
		if err != nil {
			return
		}
		l.Blocks(&metadata.Info{Name: name})
		if name := fold(name); fold(name) != name {
			t.Fatalf("folding %q twice gives %q", name, fold(name))
		}
	})
}
