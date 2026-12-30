// Package store keeps the index in SQLite.
package store

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"dhtective/internal/metadata"
	"dhtective/internal/text"
)

// maxPending bounds the sightings kept in memory between flushes.
const maxPending = 100_000

// migrations bring the schema from version i to i+1. Never edit an entry that
// has been released; append a new one.
var migrations = []string{`
CREATE TABLE torrents (
	id         INTEGER PRIMARY KEY,
	hash       BLOB    NOT NULL UNIQUE CHECK (length(hash) = 20),
	name       TEXT    NOT NULL,
	size       INTEGER NOT NULL,
	file_count INTEGER NOT NULL, -- may exceed the number of rows in files
	first_seen INTEGER NOT NULL, -- times are Unix seconds
	last_seen  INTEGER NOT NULL,
	seeders    INTEGER,          -- estimate; NULL if unknown
	seeders_at INTEGER           -- when it was estimated
) STRICT;

CREATE TABLE files (
	torrent_id INTEGER NOT NULL REFERENCES torrents (id) ON DELETE CASCADE,
	n          INTEGER NOT NULL,
	path       TEXT    NOT NULL,
	size       INTEGER NOT NULL,
	PRIMARY KEY (torrent_id, n)
) STRICT, WITHOUT ROWID;

-- The search index refers to torrents instead of holding a copy of the names.
CREATE VIRTUAL TABLE torrents_fts USING fts5 (
	name, content = 'torrents', content_rowid = 'id',
	tokenize = 'unicode61 remove_diacritics 2'
);
CREATE TRIGGER torrents_insert AFTER INSERT ON torrents BEGIN
	INSERT INTO torrents_fts (rowid, name) VALUES (new.id, new.name);
END;
CREATE TRIGGER torrents_delete AFTER DELETE ON torrents BEGIN
	INSERT INTO torrents_fts (torrents_fts, rowid, name) VALUES ('delete', old.id, old.name);
END;
CREATE TRIGGER torrents_rename AFTER UPDATE OF name ON torrents BEGIN
	INSERT INTO torrents_fts (torrents_fts, rowid, name) VALUES ('delete', old.id, old.name);
	INSERT INTO torrents_fts (rowid, name) VALUES (new.id, new.name);
END;
`, `
-- Make file names searchable. The index no longer refers to a table, because
-- its text comes from two. Save fills it; names and files never change later.
DROP TRIGGER torrents_insert;
DROP TRIGGER torrents_delete;
DROP TRIGGER torrents_rename;
DROP TABLE torrents_fts;
CREATE VIRTUAL TABLE torrents_fts USING fts5 (
	name, files, content = '', contentless_delete = 1,
	tokenize = 'unicode61 remove_diacritics 2'
);
CREATE TRIGGER torrents_delete AFTER DELETE ON torrents BEGIN
	DELETE FROM torrents_fts WHERE rowid = old.id;
END;
INSERT INTO torrents_fts (rowid, name, files)
	SELECT id, name, coalesce((
		SELECT group_concat(path, char(10)) FROM files
		WHERE torrent_id = torrents.id AND path <> torrents.name
	), '') FROM torrents;
`, `
-- Index each character of Chinese and similar scripts as a word, so that they
-- can be searched.
DROP TABLE torrents_fts;
CREATE VIRTUAL TABLE torrents_fts USING fts5 (
	name, files, content = '', contentless_delete = 1,
	tokenize = 'unicode61 remove_diacritics 2'
);
INSERT INTO torrents_fts (rowid, name, files)
	SELECT id, separate_words(name), separate_words(coalesce((
		SELECT group_concat(path, char(10)) FROM files
		WHERE torrent_id = torrents.id AND path <> torrents.name
	), '')) FROM torrents;
`, `
-- Find the torrents whose seeders are most in need of an estimate. Unlike
-- seeders_at, scraped_at also counts attempts that nobody answered.
ALTER TABLE torrents ADD COLUMN scraped_at INTEGER NOT NULL DEFAULT 0;
UPDATE torrents SET scraped_at = seeders_at WHERE seeders_at IS NOT NULL;
CREATE INDEX torrents_scraped ON torrents (scraped_at, id DESC);
`, `
-- The full infohashes, for magnet links: hash may be a shortened v2 one. Hybrid
-- torrents have both. Torrents stored before this have neither until their
-- metadata is fetched again.
ALTER TABLE torrents ADD COLUMN v1 BLOB CHECK (length(v1) = 20);
ALTER TABLE torrents ADD COLUMN v2 BLOB CHECK (length(v2) = 32);
`, `
-- Find torrents by either full infohash. A v1 torrent's v1 is the same as its
-- hash, which has an index already, so only hybrids need the first one.
CREATE INDEX torrents_v1 ON torrents (v1) WHERE v2 IS NOT NULL;
CREATE INDEX torrents_v2 ON torrents (v2) WHERE v2 IS NOT NULL;
`}

// Store is the database. It is safe for concurrent use.
type Store struct {
	db   *sql.DB // one connection, for the crawler
	read *sql.DB // read-only connections, for the web interface
	now  func() time.Time

	maxFiles int // stored per torrent

	mu    sync.Mutex
	seen  map[[20]byte]int64 // sightings not yet written, with their times
	total int64
}

// Open opens the database, creating or upgrading it as needed. It stores up
// to maxFiles files per torrent.
func Open(path string, maxFiles int) (*Store, error) {
	db, err := connect(path, url.Values{
		"_txlock": {"immediate"},
		"_pragma": {
			"busy_timeout(5000)",
			"journal_mode(WAL)",
			"synchronous(NORMAL)",
			"foreign_keys(1)",
			"temp_store(MEMORY)", // the container's file system is read-only
		},
	})
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // SQLite allows only one writer anyway
	s := &Store{db: db, now: time.Now, maxFiles: maxFiles, seen: map[[20]byte]int64{}}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, fmt.Errorf("preparing %s: %w", path, err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM torrents`).Scan(&s.total); err != nil {
		db.Close()
		return nil, err
	}
	s.read, err = connect(path, url.Values{
		"mode":    {"ro"},
		"_pragma": {"busy_timeout(5000)", "query_only(1)", "temp_store(MEMORY)"},
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	s.read.SetMaxOpenConns(4)
	return s, nil
}

func connect(path string, options url.Values) (*sql.DB, error) {
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: options.Encode()}
	return sql.Open("sqlite", dsn.String())
}

func (s *Store) migrate() error {
	var version int
	if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	if version > len(migrations) {
		return fmt.Errorf("database version %d is newer than this program", version)
	}
	for ; version < len(migrations); version++ {
		err := s.inTx(func(tx *sql.Tx) error {
			if _, err := tx.Exec(migrations[version]); err != nil {
				return err
			}
			_, err := tx.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, version+1))
			return err
		})
		if err != nil {
			return fmt.Errorf("upgrading to version %d: %w", version+1, err)
		}
	}
	return nil
}

func (s *Store) inTx(work func(*sql.Tx) error) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() // does nothing after a commit
	if err := work(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Close writes pending sightings and closes the database.
func (s *Store) Close() error {
	return errors.Join(s.read.Close(), s.Flush(), s.db.Close())
}

// Len returns the number of torrents stored.
func (s *Store) Len() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.total
}

// Has reports whether a torrent is stored completely. It is false for those
// stored by older versions without their full infohashes, and for those stored
// with fewer files than the limit now allows, so that they are fetched again.
func (s *Store) Has(hash [20]byte) (known bool, err error) {
	err = s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM torrents
		WHERE hash = ? AND (v1 IS NOT NULL OR v2 IS NOT NULL)
		AND (SELECT count(*) FROM files WHERE torrent_id = id) >= min(file_count, ?))`,
		hash[:], s.maxFiles).Scan(&known)
	return known, err
}

// Save stores a torrent with its largest files, up to the limit; info.Files is
// shortened to those. If the torrent is already there, only last seen and the
// full infohashes change, and the files if there are now more of them.
func (s *Store) Save(hash [20]byte, info *metadata.Info) error {
	info.KeepLargest(s.maxFiles)
	now := s.now().Unix()
	added := false
	err := s.inTx(func(tx *sql.Tx) error {
		// RETURNING, because the search index's own inserts can disturb
		// LastInsertId.
		var id int64
		err := tx.QueryRow(`
			INSERT INTO torrents (hash, name, size, file_count, first_seen, last_seen, v1, v2)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (hash) DO NOTHING RETURNING id`,
			hash[:], info.Name, info.Size, info.FileCount, now, now, info.V1, info.V2).Scan(&id)
		if err == nil {
			added = true
			return saveFiles(tx, id, info.Name, info.Files)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		var name string
		var stored int
		err = tx.QueryRow(`UPDATE torrents SET last_seen = max(last_seen, ?), v1 = ?, v2 = ? WHERE hash = ?
			RETURNING id, name, (SELECT count(*) FROM files WHERE torrent_id = id)`,
			now, info.V1, info.V2, hash[:]).Scan(&id, &name, &stored)
		if err != nil || len(info.Files) <= stored {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM files WHERE torrent_id = ?`, id); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM torrents_fts WHERE rowid = ?`, id); err != nil {
			return err
		}
		return saveFiles(tx, id, name, info.Files)
	})
	if err == nil && added {
		s.mu.Lock()
		s.total++
		s.mu.Unlock()
	}
	return err
}

// saveFiles stores the files of a torrent that has none, and makes the torrent
// searchable.
func saveFiles(tx *sql.Tx, id int64, name string, files []metadata.File) error {
	insert, err := tx.Prepare(`INSERT INTO files (torrent_id, n, path, size) VALUES (?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer insert.Close()
	var paths []string
	for n, f := range files {
		if _, err := insert.Exec(id, n, f.Path, f.Size); err != nil {
			return err
		}
		if f.Path != name { // as in most single-file torrents
			paths = append(paths, f.Path)
		}
	}
	_, err = tx.Exec(`INSERT INTO torrents_fts (rowid, name, files) VALUES (?, ?, ?)`,
		id, text.Separate(name), text.Separate(strings.Join(paths, "\n")))
	return err
}

// ScrapeDue returns up to limit torrents that were not scraped in the last
// maxAge. Those never scraped come first, newest first, and then those whose
// last scrape is longest ago.
func (s *Store) ScrapeDue(maxAge time.Duration, limit int) ([][20]byte, error) {
	rows, err := s.db.Query(`SELECT hash FROM torrents WHERE scraped_at <= ?
		ORDER BY scraped_at, id DESC LIMIT ?`, s.now().Add(-maxAge).Unix(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var due [][20]byte
	for rows.Next() {
		var hash []byte
		if err := rows.Scan(&hash); err != nil {
			return nil, err
		}
		due = append(due, [20]byte(hash)) // the schema checks the length
	}
	return due, rows.Err()
}

// SetSeeders stores the result of a scrape. A negative number means that there
// was no answer: the previous estimate, if any, is kept.
func (s *Store) SetSeeders(hash [20]byte, seeders int) error {
	now := s.now().Unix()
	if seeders < 0 {
		_, err := s.db.Exec(`UPDATE torrents SET scraped_at = ? WHERE hash = ?`, now, hash[:])
		return err
	}
	_, err := s.db.Exec(`UPDATE torrents SET seeders = ?, seeders_at = ?, scraped_at = ? WHERE hash = ?`,
		seeders, now, now, hash[:])
	return err
}

// Seen notes that an infohash was just seen. Flush writes it to the torrent's
// last seen time, if that torrent is stored.
func (s *Store) Seen(hash [20]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.seen[hash]; ok || len(s.seen) < maxPending {
		s.seen[hash] = s.now().Unix()
	}
}

// Flush writes the sightings collected by Seen. On failure they are kept for
// the next attempt.
func (s *Store) Flush() error {
	s.mu.Lock()
	seen := s.seen
	s.seen = map[[20]byte]int64{}
	s.mu.Unlock()
	if len(seen) == 0 {
		return nil
	}
	err := s.inTx(func(tx *sql.Tx) error {
		update, err := tx.Prepare(`UPDATE torrents SET last_seen = max(last_seen, ?) WHERE hash = ?`)
		if err != nil {
			return err
		}
		defer update.Close()
		for hash, at := range seen {
			if _, err := update.Exec(at, hash[:]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		for hash, at := range seen {
			if _, newer := s.seen[hash]; !newer && len(s.seen) < maxPending {
				s.seen[hash] = at
			}
		}
	}
	return err
}
