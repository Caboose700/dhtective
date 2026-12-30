package store

import (
	"bytes"
	"context"
	"database/sql"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"dhtective/internal/metadata"
)

func open(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// clock replaces the store's clock with one the test controls.
func clock(s *Store) *time.Time {
	now := time.Unix(1_000_000, 0)
	s.now = func() time.Time { return now }
	return &now
}

func info(name string) *metadata.Info {
	return &metadata.Info{Name: name, Size: 3, FileCount: 5, V1: make([]byte, 20),
		Files: []metadata.File{{Path: "a/b.txt", Size: 1}, {Path: "c", Size: 2}}}
}

func query[T any](t *testing.T, s *Store, q string, args ...any) T {
	t.Helper()
	var v T
	if err := s.db.QueryRow(q, args...).Scan(&v); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return v
}

func search(t *testing.T, s *Store, q string) int {
	t.Helper()
	return query[int](t, s, `SELECT count(*) FROM torrents_fts WHERE torrents_fts MATCH ?`, q)
}

func TestSaveAndSightings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	s := open(t, path)
	now := clock(s)
	hash := [20]byte{1}

	if mode := query[string](t, s, `PRAGMA journal_mode`); mode != "wal" {
		t.Errorf("journal mode is %q", mode)
	}
	if known, err := s.Has(hash); known || err != nil {
		t.Fatalf("empty store: known=%v err=%v", known, err)
	}
	if err := s.Save(hash, info("First")); err != nil {
		t.Fatal(err)
	}
	if n := query[int](t, s, `SELECT count(*) FROM files WHERE path = 'a/b.txt' AND size = 1`); n != 1 {
		t.Error("file was not stored")
	}
	if n := query[int](t, s, `SELECT file_count FROM torrents`); n != 5 {
		t.Errorf("file_count = %d", n)
	}

	times := func(first, last int64) {
		t.Helper()
		if got := query[int64](t, s, `SELECT first_seen FROM torrents`); got != first {
			t.Errorf("first_seen = %d, want %d", got, first)
		}
		if got := query[int64](t, s, `SELECT last_seen FROM torrents`); got != last {
			t.Errorf("last_seen = %d, want %d", got, last)
		}
	}
	times(1_000_000, 1_000_000)

	*now = now.Add(time.Hour)
	s.Seen(hash)
	s.Seen([20]byte{99}) // unknown, so it must not create anything
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	times(1_000_000, 1_003_600)

	*now = now.Add(time.Hour)
	if err := s.Save(hash, info("Second")); err != nil {
		t.Fatal(err)
	}
	times(1_000_000, 1_007_200)
	if s.Len() != 1 || query[string](t, s, `SELECT name FROM torrents`) != "First" {
		t.Error("saving twice changed more than last_seen")
	}

	// Closing must not lose sightings, and the data must survive a restart.
	*now = now.Add(time.Hour)
	s.Seen(hash)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open(t, path)
	times(1_000_000, 1_010_800)
	if s.Len() != 1 {
		t.Errorf("Len = %d after reopening", s.Len())
	}
}

func TestChangedFileLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	hash, small := [20]byte{1}, [20]byte{2}
	var s *Store
	reopen := func(maxFiles int) {
		t.Helper()
		if s != nil {
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
		}
		var err error
		if s, err = Open(path, maxFiles); err != nil {
			t.Fatal(err)
		}
	}
	defer func() { s.Close() }()
	save := func(hash [20]byte, name string, files ...metadata.File) {
		t.Helper()
		if err := s.Save(hash, &metadata.Info{Name: name, Size: 10, FileCount: len(files),
			V1: make([]byte, 20), Files: files}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(step string, wantKnown bool, wantFiles ...string) {
		t.Helper()
		if known, err := s.Has(hash); known != wantKnown || err != nil {
			t.Errorf("%s: known=%v err=%v, want %v", step, known, err, wantKnown)
		}
		if known, err := s.Has(small); !known || err != nil {
			t.Errorf("%s: the torrent with all its files: known=%v err=%v", step, known, err)
		}
		_, files, err := s.Get(context.Background(), hash[:])
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, f := range files {
			got = append(got, f.Path)
		}
		if !slices.Equal(got, wantFiles) {
			t.Errorf("%s: files %v, want %v", step, got, wantFiles)
		}
		for _, word := range []string{"alpha", "beta", "gamma", "delta"} {
			want := 0
			if slices.Contains(wantFiles, word) {
				want = 1
			}
			if n := search(t, s, word); n != want {
				t.Errorf("%s: search %q found %d, want %d", step, word, n, want)
			}
		}
		if search(t, s, "pack") != 1 || s.Len() != 2 {
			t.Errorf("%s: the torrent is not stored exactly once", step)
		}
	}

	// Always the whole torrent, as the crawler passes it.
	savePack := func() {
		t.Helper()
		save(hash, "Pack", metadata.File{Path: "alpha", Size: 2}, metadata.File{Path: "beta", Size: 4},
			metadata.File{Path: "gamma", Size: 1}, metadata.File{Path: "delta", Size: 3})
	}

	reopen(2)
	savePack()
	save(small, "Small", metadata.File{Path: "only", Size: 10})
	check("saved", true, "beta", "delta")

	reopen(3)
	check("raised", false, "beta", "delta")
	savePack()
	check("fetched again", true, "alpha", "beta", "delta")

	reopen(1)
	check("lowered", true, "alpha", "beta", "delta")
	savePack()
	check("saved with a lower limit", true, "alpha", "beta", "delta")

	reopen(100) // more than the torrent has
	check("raised again", false, "alpha", "beta", "delta")
	savePack()
	check("complete", true, "alpha", "beta", "gamma", "delta")
}

func TestSeeders(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "test.db"))
	now := clock(s)
	const day = 24 * time.Hour
	set := func(hash byte, seeders int) {
		t.Helper()
		if err := s.SetSeeders([20]byte{hash}, seeders); err != nil {
			t.Fatal(err)
		}
	}
	due := func(want ...byte) {
		t.Helper()
		hashes, err := s.ScrapeDue(day, 3)
		if err != nil {
			t.Fatal(err)
		}
		var got []byte
		for _, h := range hashes {
			got = append(got, h[0])
		}
		if !slices.Equal(got, want) {
			t.Errorf("due: %v, want %v", got, want)
		}
	}
	for i := range 4 {
		if err := s.Save([20]byte{byte(i + 1)}, info("x")); err != nil {
			t.Fatal(err)
		}
	}
	if known, err := s.Has([20]byte{1}); !known || err != nil {
		t.Errorf("known=%v err=%v", known, err)
	}
	due(4, 3, 2) // never scraped: newest first, up to the limit

	set(4, 42)
	set(3, -1) // nobody answered, but it was tried
	due(2, 1)
	if n := query[int](t, s, `SELECT count(*) FROM torrents WHERE seeders IS NULL AND seeders_at IS NULL`); n != 3 {
		t.Errorf("%d torrents without an estimate, want 3", n)
	}

	*now = now.Add(time.Hour)
	set(2, 0)
	set(1, 7)
	due()

	*now = now.Add(day)
	due(4, 3, 2) // the oldest scrapes first
	set(4, -1)
	hash := [20]byte{4}
	if n := query[int](t, s, `SELECT seeders FROM torrents WHERE hash = ?`, hash[:]); n != 42 {
		t.Errorf("a failed scrape changed the estimate to %d", n)
	}
}

func TestFullTextSearch(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "test.db"))
	for i, name := range []string{"Debian.12_netinst-amd64", "Café del Mar", "Ubuntu 24.04"} {
		if err := s.Save([20]byte{byte(i)}, info(name)); err != nil {
			t.Fatal(err)
		}
	}
	for q, want := range map[string]int{
		"debian": 1, "netinst": 1, "cafe": 1, "ubu*": 1, "fedora": 0,
		"files : txt": 3, "name : txt": 0, "ubuntu AND txt": 1,
	} {
		if got := search(t, s, q); got != want {
			t.Errorf("search %q found %d, want %d", q, got, want)
		}
	}
	if _, err := s.db.Exec(`DELETE FROM torrents WHERE name LIKE 'Debian%'`); err != nil {
		t.Fatal(err)
	}
	if search(t, s, "debian") != 0 || search(t, s, "txt") != 2 {
		t.Error("the search index does not follow deletions")
	}
	if n := query[int](t, s, `SELECT count(*) FROM files`); n != 4 {
		t.Errorf("%d files left after deleting a torrent, want 4", n)
	}
}

// TestUpgrade starts with a version 1 database, as milestone 2 created it.
func TestUpgrade(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{migrations[0], `
		INSERT INTO torrents VALUES (7, zeroblob(20), 'Ubuntu电影', 3, 2, 100, 200, 5, 200);
		INSERT INTO files VALUES (7, 0, 'docs/readme.txt', 1), (7, 1, 'Ubuntu电影', 2);
		INSERT INTO torrents VALUES (8, randomblob(20), 'No files', 0, 0, 100, 200, NULL, NULL);
		PRAGMA user_version = 1`} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()

	s := open(t, path)
	if s.Len() != 2 || query[int](t, s, `SELECT count(*) FROM files`) != 2 {
		t.Error("the upgrade lost data")
	}
	if at := query[int](t, s, `SELECT scraped_at FROM torrents WHERE id = 7`); at != 200 {
		t.Errorf("scraped_at = %d after the upgrade, want 200", at)
	}
	if due, err := s.ScrapeDue(0, 1); err != nil || len(due) != 1 || due[0] == ([20]byte{}) {
		t.Errorf("the torrent without an estimate is not due first: %v %v", due, err)
	}
	for q, want := range map[string]int{"ubuntu": 1, "readme": 1, "files : ubuntu": 0, "files": 1, "\u5f71": 1} {
		if got := search(t, s, q); got != want {
			t.Errorf("search %q found %d, want %d", q, got, want)
		}
	}

	// Its full infohashes are unknown, so it must be fetched again, once.
	var hash [20]byte
	if known, err := s.Has(hash); known || err != nil {
		t.Errorf("before fetching again: known=%v err=%v", known, err)
	}
	again := info("Ubuntu电影")
	again.V1, again.V2 = nil, bytes.Repeat([]byte{2}, 32)
	if err := s.Save(hash, again); err != nil {
		t.Fatal(err)
	}
	if known, err := s.Has(hash); !known || err != nil {
		t.Errorf("after fetching again: known=%v err=%v", known, err)
	}
	tor, files, err := s.Get(context.Background(), hash[:])
	if err != nil {
		t.Fatal(err)
	}
	if tor.V1 != nil || !bytes.Equal(tor.V2, again.V2) || tor.FirstSeen.Unix() != 100 || len(files) != 2 || s.Len() != 2 {
		t.Errorf("after fetching again: %+v, %d files, %d torrents", tor, len(files), s.Len())
	}
}

func TestHostileText(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "test.db"))
	name := `'); DROP TABLE torrents; -- " * NEAR(`
	if err := s.Save([20]byte{1}, info(name)); err != nil {
		t.Fatal(err)
	}
	if got := query[string](t, s, `SELECT name FROM torrents`); got != name {
		t.Errorf("stored %q", got)
	}
}

func TestFlushFailureKeepsSightings(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "test.db"), 2)
	if err != nil {
		t.Fatal(err)
	}
	s.db.Close()
	s.Seen([20]byte{1})
	if err := s.Flush(); err == nil {
		t.Fatal("flushing to a closed database succeeded")
	}
	if len(s.seen) != 1 {
		t.Error("the sighting was lost")
	}
}

func TestNewerDatabaseRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	s := open(t, path)
	if _, err := s.db.Exec(`PRAGMA user_version = 999`); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if s, err := Open(path, 2); err == nil {
		s.Close()
		t.Error("a database from a newer version was opened")
	}
}
