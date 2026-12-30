package metadata

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestParseSingleFile(t *testing.T) {
	info, err := ParseInfo([]byte("d6:lengthi42e4:name5:a.iso12:piece lengthi16384e6:pieces0:e"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Name != "a.iso" || info.Size != 42 || info.FileCount != 1 || info.Files[0] != (File{"a.iso", 42}) {
		t.Errorf("got %+v", info)
	}
}

func TestParseMultiFile(t *testing.T) {
	info, err := ParseInfo([]byte("d5:filesl" +
		"d6:lengthi1e4:pathl3:sub1:xee" +
		"d4:attr1:p6:lengthi100e4:pathl4:.pad3:100ee" +
		"d6:lengthi2e4:pathl1:?e10:path.utf-8l2:\u00e9ee" +
		"e4:name3:old10:name.utf-83:newe"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Name != "new" || info.Size != 3 || info.FileCount != 2 ||
		info.Files[0] != (File{"sub/x", 1}) || info.Files[1] != (File{"é", 2}) {
		t.Errorf("got %+v", info)
	}
}

func TestParseV2(t *testing.T) {
	root := strings.Repeat("r", 32)
	info, err := ParseInfo([]byte("d9:file treed" +
		"1:bd0:d6:lengthi2e11:pieces root32:" + root + "ee" +
		"1:dd1:ad0:d6:lengthi1e11:pieces root32:" + root + "eee" +
		"e12:meta versioni2e4:name1:ne"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Name != "n" || info.Size != 3 || info.FileCount != 2 ||
		info.Files[0] != (File{"b", 2}) || info.Files[1] != (File{"d/a", 1}) {
		t.Errorf("got %+v", info)
	}
}

func TestInfohashes(t *testing.T) {
	const tree = "9:file treed1:xd0:d6:lengthi1eeee"
	for name, c := range map[string]struct {
		in     string
		v1, v2 bool
	}{
		"v1 single file":     {"d6:lengthi1e4:name1:xe", true, false},
		"v1 multiple files":  {"d5:filesld6:lengthi1e4:pathl1:xeee4:name1:ne", true, false},
		"v2":                 {"d" + tree + "12:meta versioni2e4:name1:xe", false, true},
		"hybrid single file": {"d" + tree + "6:lengthi1e12:meta versioni2e4:name1:xe", true, true},
		"hybrid multiple files": {"d" + tree + "5:filesld6:lengthi1e4:pathl1:xeee" +
			"12:meta versioni2e4:name1:ne", true, true},
	} {
		info, err := ParseInfo([]byte(c.in))
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		var v1, v2 []byte
		if c.v1 {
			sum := sha1.Sum([]byte(c.in))
			v1 = sum[:]
		}
		if c.v2 {
			sum := sha256.Sum256([]byte(c.in))
			v2 = sum[:]
		}
		if !bytes.Equal(info.V1, v1) || !bytes.Equal(info.V2, v2) || info.FileCount != 1 {
			t.Errorf("%s: got %+v", name, info)
		}
	}
}

func TestKeepLargest(t *testing.T) {
	files := []File{{"a", 1}, {"b", 9}, {"c", 5}, {"d", 5}, {"e", 7}}
	for n, want := range map[int]string{0: "", 1: "b", 3: "bce", 5: "abcde", 9: "abcde"} {
		info := &Info{Files: files, FileCount: 5, Size: 27}
		info.KeepLargest(n)
		got := ""
		for _, f := range info.Files {
			got += f.Path
		}
		if got != want || info.FileCount != 5 || info.Size != 27 {
			t.Errorf("KeepLargest(%d) kept %q, want %q; %+v", n, got, want, info)
		}
	}
	if len(files) != 5 || files[0].Path != "a" {
		t.Error("the original list was changed")
	}
}

func TestParseRejects(t *testing.T) {
	for name, in := range map[string]string{
		"empty":         "",
		"no files":      "d4:name1:xe",
		"negative size": "d6:lengthi-1e4:name1:xe",
		"overflow": "d5:filesld6:lengthi9223372036854775807e4:pathl1:aeed6:lengthi1e4:pathl1:bee" +
			"e4:name1:xe",
		"trailing":  "d6:lengthi1e4:name1:xeJUNK",
		"deep tree": "d9:file tree" + strings.Repeat("d1:a", 500) + strings.Repeat("e", 500) + "4:name1:xe",
	} {
		if info, err := ParseInfo([]byte(in)); err == nil {
			t.Errorf("%s was accepted: %+v", name, info)
		}
	}
}

func TestClean(t *testing.T) {
	for in, want := range map[string]string{
		"plain":                  "plain",
		"a\x00b\nc\x1b[31m":      "abc[31m",
		"bad\xffutf8":            "bad\uFFFDutf8",
		"exe.\u202Egpj":          "exe.gpj",
		" spaces ":               "spaces",
		strings.Repeat("é", 600): strings.Repeat("é", maxNameLen/2),
	} {
		if got := clean(in, maxNameLen); got != want {
			t.Errorf("clean(%q) = %q, want %q", in, got, want)
		}
	}
	if got := joinPath([]string{"..", "a/b", "", "c"}); got != "../a_b/c" {
		t.Errorf("joinPath = %q", got)
	}
}

func TestMatches(t *testing.T) {
	b := []byte("some metadata")
	v2 := sha256.Sum256(b)
	if !Matches(b, sha1.Sum(b)) || !Matches(b, [20]byte(v2[:20])) {
		t.Error("correct metadata was rejected")
	}
	if Matches(append(b, '!'), sha1.Sum(b)) {
		t.Error("altered metadata was accepted")
	}
}

func FuzzParseInfo(f *testing.F) {
	f.Add([]byte("d6:lengthi42e4:name5:a.isoe"))
	f.Add([]byte("d5:filesld6:lengthi1e4:pathl3:sub1:xeee4:name1:ne"))
	f.Add([]byte("d9:file treed1:bd0:d6:lengthi2eeee4:name1:ne")) // a v2 torrent
	f.Fuzz(func(t *testing.T, b []byte) {
		info, err := ParseInfo(b)
		if err != nil {
			return
		}
		if info.Size < 0 || info.FileCount < 1 || len(info.Files) != info.FileCount {
			t.Fatalf("impossible result: %+v", info)
		}
		check := func(s string, limit int) {
			if len(s) > limit || !utf8.ValidString(s) || strings.ContainsAny(s, "\x00\n\x1b") {
				t.Fatalf("unsafe string %q", s)
			}
		}
		check(info.Name, maxNameLen)
		for _, file := range info.Files {
			check(file.Path, maxPathLen)
			if file.Size < 0 {
				t.Fatalf("negative size: %+v", file)
			}
		}
	})
}

func ExampleParseInfo() {
	info, _ := ParseInfo([]byte("d6:lengthi42e4:name5:a.isoe"))
	fmt.Println(info.Name, info.Size)
	// Output: a.iso 42
}
