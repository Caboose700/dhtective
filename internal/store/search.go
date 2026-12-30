package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"time"
	"unicode"

	"modernc.org/sqlite"

	"dhtective/internal/metadata"
	"dhtective/internal/text"
)

// maxTerms bounds the cost of a search.
const maxTerms = 20

func init() {
	// Used by migrations; Save calls text.Separate directly.
	sqlite.MustRegisterDeterministicScalarFunction("separate_words", 1,
		func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
			s, _ := args[0].(string)
			return text.Separate(s), nil
		})
}

// Torrent is a stored torrent without its files.
type Torrent struct {
	Hash      [20]byte
	Name      string
	Size      int64
	FileCount int
	FirstSeen time.Time
	LastSeen  time.Time
	Seeders   int // -1 if unknown

	// The full infohashes, as in metadata.Info. Both are nil if the torrent was
	// stored by an older version and not fetched again since.
	V1, V2 []byte
}

// Infohash returns the hash to refer to the torrent by: the full v1 one if it
// has that, or else the full v2 one. If neither is known it is Hash, which may
// be a shortened v2 one.
func (t Torrent) Infohash() []byte {
	switch {
	case t.V1 != nil:
		return t.V1
	case t.V2 != nil:
		return t.V2
	}
	return t.Hash[:]
}

// Sort is an order of search results.
type Sort string

// The available orders.
const (
	ByRelevance Sort = "relevance"
	BySeeders   Sort = "seeders"
	ByFirstSeen Sort = "new"
	ByLastSeen  Sort = "seen"
	BySize      Sort = "size"
)

var orderBy = map[Sort]string{
	// A match in the torrent's name counts far more than one in a file name.
	ByRelevance: `bm25(torrents_fts, 10.0, 1.0), t.id DESC`,
	BySeeders:   `t.seeders DESC NULLS LAST, t.id DESC`,
	ByFirstSeen: `t.id DESC`,
	ByLastSeen:  `t.last_seen DESC, t.id DESC`,
	BySize:      `t.size DESC, t.id DESC`,
}

// Valid reports whether s is one of the available orders.
func (s Sort) Valid() bool { return orderBy[s] != "" }

// QueryError is a problem with what the user typed.
type QueryError string

func (e QueryError) Error() string { return string(e) }

const columns = `t.hash, t.name, t.size, t.file_count, t.first_seen, t.last_seen, t.seeders, t.v1, t.v2`

func scan(row interface{ Scan(...any) error }, extra ...any) (Torrent, error) {
	var t Torrent
	var hash []byte
	var first, last int64
	var seeders sql.NullInt64
	err := row.Scan(append([]any{&hash, &t.Name, &t.Size, &t.FileCount, &first, &last, &seeders, &t.V1, &t.V2}, extra...)...)
	if err != nil {
		return t, err
	}
	copy(t.Hash[:], hash)
	t.FirstSeen, t.LastSeen = time.Unix(first, 0), time.Unix(last, 0)
	t.Seeders = -1
	if seeders.Valid {
		t.Seeders = int(seeders.Int64)
	}
	return t, nil
}

// Search finds torrents by their name and file names. An empty query returns
// the newest torrents, whatever the order.
func (s *Store) Search(ctx context.Context, query string, sort Sort, limit, offset int) ([]Torrent, error) {
	order, ok := orderBy[sort]
	if !ok {
		return nil, QueryError("Unknown sort order.")
	}
	var rows *sql.Rows
	var err error
	if strings.TrimSpace(query) == "" {
		rows, err = s.read.QueryContext(ctx,
			`SELECT `+columns+` FROM torrents t ORDER BY t.id DESC LIMIT ? OFFSET ?`, limit, offset)
	} else {
		var match string
		if match, err = matchExpression(query); err != nil {
			return nil, err
		}
		rows, err = s.read.QueryContext(ctx,
			`SELECT `+columns+` FROM torrents_fts JOIN torrents t ON t.id = torrents_fts.rowid
			WHERE torrents_fts MATCH ? ORDER BY `+order+` LIMIT ? OFFSET ?`, match, limit, offset)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var found []Torrent
	for rows.Next() {
		t, err := scan(rows)
		if err != nil {
			return nil, err
		}
		found = append(found, t)
	}
	return found, rows.Err()
}

// getQuery finds a torrent by an infohash (?2) or the 20 bytes that the DHT uses
// for it (?1). The 20 bytes of a full v2 hash only count for torrents stored by
// an older version, whose full hashes are unknown. A hybrid may be stored under
// each of its hashes; whichever is asked for, the one under its v1 hash is
// preferred.
const getQuery = `SELECT ` + columns + `, t.id FROM torrents t WHERE t.id IN (
		SELECT id FROM torrents WHERE hash = ?1 AND (length(?2) = 20 OR (v1 IS NULL AND v2 IS NULL))
		UNION ALL SELECT id FROM torrents WHERE v1 = ?2 AND v2 IS NOT NULL
		UNION ALL SELECT id FROM torrents WHERE v2 = ?2
	) ORDER BY t.hash = t.v1 DESC, t.id LIMIT 1`

// Get returns one torrent and its stored files, or nil if it is unknown. The
// hash is a v1 infohash, a v2 one, or a v2 one cut to 20 bytes if the torrent
// was found under that.
func (s *Store) Get(ctx context.Context, hash []byte) (*Torrent, []metadata.File, error) {
	if len(hash) != 20 && len(hash) != 32 {
		return nil, nil, nil
	}
	var id int64
	t, err := scan(s.read.QueryRowContext(ctx, getQuery, hash[:20], hash), &id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	rows, err := s.read.QueryContext(ctx, `SELECT path, size FROM files WHERE torrent_id = ? ORDER BY n`, id)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var files []metadata.File
	for rows.Next() {
		var f metadata.File
		if err := rows.Scan(&f.Path, &f.Size); err != nil {
			return nil, nil, err
		}
		files = append(files, f)
	}
	return &t, files, rows.Err()
}

// matchExpression turns what the user typed into an FTS5 expression. All words
// must match. It understands "exact phrases", -excluded words and prefix*.
// Every term is quoted, so FTS5's own syntax can't be reached.
func matchExpression(query string) (string, error) {
	var include, exclude []string
	for rest := strings.TrimSpace(query); rest != ""; rest = strings.TrimSpace(rest) {
		if len(include)+len(exclude) >= maxTerms {
			return "", QueryError("That search has too many words.")
		}
		excluded := false
		if after, ok := strings.CutPrefix(rest, "-"); ok {
			excluded, rest = true, after
		}
		var term string
		prefix := false
		if after, ok := strings.CutPrefix(rest, `"`); ok {
			term, rest, _ = strings.Cut(after, `"`)
		} else {
			end := strings.IndexFunc(rest, func(r rune) bool { return r == '"' || unicode.IsSpace(r) })
			if end < 0 {
				end = len(rest)
			}
			term, rest = rest[:end], rest[end:]
			prefix = strings.HasSuffix(term, "*")
		}
		if !strings.ContainsFunc(term, func(r rune) bool { return unicode.IsLetter(r) || unicode.IsNumber(r) }) {
			continue // nothing the index could contain
		}
		expr := `"` + strings.ReplaceAll(text.Separate(term), "\x00", " ") + `"`
		if prefix {
			expr += " *"
		}
		if excluded {
			exclude = append(exclude, expr)
		} else {
			include = append(include, expr)
		}
	}
	if len(include) == 0 {
		return "", QueryError("Type at least one word to look for.")
	}
	match := "(" + strings.Join(include, " AND ") + ")"
	if len(exclude) > 0 {
		match += " NOT (" + strings.Join(exclude, " OR ") + ")"
	}
	return match, nil
}
