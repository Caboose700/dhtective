package text

import "testing"

func TestSeparate(t *testing.T) {
	for in, want := range map[string]string{
		"":                       "",
		"Plain café":             "Plain café",
		"\u56fd\u8bed1080P":      " \u56fd  \u8bed 1080P",
		"x\uad11\uace0 \u0e01.y": "x \uad11  \uace0   \u0e01 .y",
	} {
		if got := Separate(in); got != want {
			t.Errorf("Separate(%q) = %q, want %q", in, got, want)
		}
	}
}
