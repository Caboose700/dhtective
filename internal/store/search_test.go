package store

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dhtective/internal/metadata"
)

func library(t testing.TB) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "test.db"), 100)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	now := time.Unix(1_000_000, 0)
	s.now = func() time.Time { now = now.Add(time.Minute); return now }
	for i, tor := range []struct {
		name, file string
		size       int64
		seeders    int
	}{
		{"Debian.12.netinst", "debian.iso", 600, 50},
		{"Ubuntu 24.04 Desktop", "ubuntu.iso", 5000, 90},
		{"Linux collection", "debian-live.iso", 9000, 3},
		{"\u56fd\u8bed\u7535\u5f711080P", "movie.mkv", 700, -1},
	} {
		hash := [20]byte{byte(i + 1)}
		if err := s.Save(hash, &metadata.Info{Name: tor.name, Size: tor.size, FileCount: 1,
			Files: []metadata.File{{Path: tor.file, Size: tor.size}}}); err != nil {
			t.Fatal(err)
		}
		if tor.seeders >= 0 {
			if err := s.SetSeeders(hash, tor.seeders); err != nil {
				t.Fatal(err)
			}
		}
	}
	return s
}

// ids searches and returns the first hash byte of each result, as digits.
func ids(t *testing.T, s *Store, query string, sort Sort, limit, offset int) string {
	t.Helper()
	found, err := s.Search(context.Background(), query, sort, limit, offset)
	if err != nil {
		t.Fatalf("%q: %v", query, err)
	}
	var b strings.Builder
	for _, f := range found {
		b.WriteByte('0' + f.Hash[0])
	}
	return b.String()
}

func TestSearch(t *testing.T) {
	s := library(t)
	for query, want := range map[string]string{
		"debian":               "13", // the name match comes first
		"DEBIAN netinst":       "1",
		"debian.12":            "1",
		"debian -netinst":      "3",
		"debian -\"live iso\"": "1",
		`"linux collection"`:   "3",
		`"collection linux"`:   "",
		"ubu*":                 "2",
		"ubu":                  "",
		"1080p":                "4",
		"\u7535\u5f71":         "4", // from the middle of a run of Chinese
		"\u5f71\u7535":         "",
		"- * debian \"\"":      "13",
		`"unclosed debian`:     "",
		"name:debian":          "", // FTS5 syntax is not available
		"debian OR ubuntu":     "",
	} {
		if got := ids(t, s, query, ByRelevance, 10, 0); got != want {
			t.Errorf("%q found %q, want %q", query, got, want)
		}
	}
}

func TestSearchOrder(t *testing.T) {
	s := library(t)
	for sort, want := range map[Sort]string{
		BySeeders: "213", BySize: "321", ByFirstSeen: "321", ByLastSeen: "321",
	} {
		if got := ids(t, s, "iso", sort, 10, 0); got != want {
			t.Errorf("%s: %q, want %q", sort, got, want)
		}
	}
	if got := ids(t, s, "  ", ByRelevance, 2, 0) + ids(t, s, "", BySize, 2, 2); got != "4321" {
		t.Errorf("newest torrents in two pages: %q", got)
	}
}

func TestSearchRejects(t *testing.T) {
	s := library(t)
	for _, query := range []string{"-debian", "...", `""`, strings.Repeat("a ", maxTerms+1)} {
		_, err := s.Search(context.Background(), query, ByRelevance, 10, 0)
		var problem QueryError
		if !errors.As(err, &problem) {
			t.Errorf("%q: got %v, want a QueryError", query, err)
		}
	}
	if _, err := s.Search(context.Background(), "x", "id; DROP TABLE torrents", 1, 0); err == nil {
		t.Error("an unknown order was accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Search(ctx, "debian", ByRelevance, 10, 0); err == nil {
		t.Error("a cancelled search succeeded")
	}
}

func TestGet(t *testing.T) {
	key := func(b byte) []byte { return append([]byte{b}, make([]byte, 19)...) }
	s := library(t)
	tor, files, err := s.Get(context.Background(), key(1))
	if err != nil || tor == nil {
		t.Fatal(tor, err)
	}
	if tor.Name != "Debian.12.netinst" || tor.Seeders != 50 || len(files) != 1 || files[0].Path != "debian.iso" {
		t.Errorf("got %+v %+v", tor, files)
	}
	if tor, _, _ := s.Get(context.Background(), key(4)); tor.Seeders != -1 {
		t.Errorf("unknown seeders became %d", tor.Seeders)
	}
	if tor, _, err := s.Get(context.Background(), key(99)); tor != nil || err != nil {
		t.Errorf("missing torrent: %v %v", tor, err)
	}
}

func TestGetByEitherHash(t *testing.T) {
	s := library(t)
	fill := func(b byte, n int) []byte { return bytes.Repeat([]byte{b}, n) }
	for _, tor := range []struct {
		name   string
		hash   []byte
		v1, v2 []byte
	}{
		{"v1", fill(0x11, 20), fill(0x11, 20), nil},
		{"v2", fill(0x22, 20), nil, fill(0x22, 32)},
		{"hybrid by v1", fill(0x33, 20), fill(0x33, 20), fill(0x34, 32)},
		{"hybrid by v2", fill(0x44, 20), fill(0x43, 20), fill(0x44, 32)},
		{"twice, second", fill(0x56, 20), fill(0x55, 20), fill(0x56, 32)},
		{"twice, first", fill(0x55, 20), fill(0x55, 20), fill(0x56, 32)},
		{"old", fill(0x66, 20), nil, nil},
	} {
		if err := s.Save([20]byte(tor.hash), &metadata.Info{Name: tor.name, V1: tor.v1, V2: tor.v2}); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		hash []byte
		want string
	}{
		{fill(0x11, 20), "v1"},
		{fill(0x11, 32), ""}, // only starts like a v1 torrent's hash
		{fill(0x22, 32), "v2"},
		{fill(0x22, 20), "v2"},
		{append(fill(0x22, 31), 0), ""}, // only the start is right
		{fill(0x33, 20), "hybrid by v1"},
		{fill(0x34, 32), "hybrid by v1"},
		{fill(0x43, 20), "hybrid by v2"},
		{fill(0x44, 32), "hybrid by v2"},
		{fill(0x55, 20), "twice, first"},
		{fill(0x56, 32), "twice, first"},
		{fill(0x66, 20), "old"},
		{fill(0x66, 32), "old"},
		{fill(0x77, 32), ""},
		{fill(0x11, 3), ""},
	} {
		tor, _, err := s.Get(context.Background(), c.hash)
		got := ""
		if tor != nil {
			got = tor.Name
		}
		if got != c.want || err != nil {
			t.Errorf("%x found %q, want %q; err=%v", c.hash, got, c.want, err)
		}
	}

	rows, err := s.read.Query(`EXPLAIN QUERY PLAN `+getQuery, fill(0x11, 20), fill(0x11, 20))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, parent, unused int
		var step string
		if err := rows.Scan(&id, &parent, &unused, &step); err != nil {
			t.Fatal(err)
		}
		if step == "SCAN t" || strings.HasPrefix(step, "SCAN torrents") {
			t.Errorf("looking up a torrent reads the whole table: %s", step)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestReadPoolCannotWrite(t *testing.T) {
	if _, err := library(t).read.Exec(`DELETE FROM torrents`); err == nil {
		t.Error("the web interface's connection can write")
	}
}

// FuzzSearch checks that nothing a user types becomes an FTS5 syntax error.
func FuzzSearch(f *testing.F) {
	s := library(f)
	for _, q := range []string{`a "b c" -d e*`, `") OR (`, "NEAR(a b)", "a\x00b", "\u7535*", `-"x`, "^a", "\xff"} {
		f.Add(q)
	}
	f.Fuzz(func(t *testing.T, query string) {
		_, err := s.Search(context.Background(), query, ByRelevance, 10, 0)
		var problem QueryError
		if err != nil && !errors.As(err, &problem) {
			t.Fatalf("%q: %v", query, err)
		}
	})
}
