// Package web is dhtective's read-only search page.
package web

import (
	"bytes"
	"context"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"html/template"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"dhtective/internal/metadata"
	"dhtective/internal/store"
)

const (
	pageSize      = 50
	maxPage       = 200
	maxQueryLen   = 200
	searchTimeout = 10 * time.Second
)

//go:embed page.html style.css
var assets embed.FS

// Index is what the pages show.
type Index interface {
	Search(ctx context.Context, query string, sort store.Sort, limit, offset int) ([]store.Torrent, error)
	Get(ctx context.Context, hash [20]byte) (*store.Torrent, []metadata.File, error)
	Len() int64
}

type server struct {
	index Index
	log   *slog.Logger
	page  *template.Template
	style []byte
}

// Handler returns the whole site. Requests must be for one of allowedHosts,
// which stops other websites from reaching it through DNS rebinding.
func Handler(index Index, allowedHosts []string, log *slog.Logger) http.Handler {
	style, err := assets.ReadFile("style.css")
	if err != nil {
		panic(err) // embedded at build time
	}
	s := &server{
		index: index,
		log:   log,
		style: style,
		page: template.Must(template.New("page.html").Funcs(template.FuncMap{
			"bytes": formatBytes,
			"ago":   func(t time.Time) string { return formatAge(time.Since(t), t) },
			"utc":   func(t time.Time) string { return t.UTC().Format("2006-01-02 15:04 UTC") },
			"count": formatCount,
			"hex":   func(h [20]byte) string { return hex.EncodeToString(h[:]) },
		}).ParseFS(assets, "page.html")),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.search)
	mux.HandleFunc("GET /torrent/{hash}", s.torrent)
	mux.HandleFunc("GET /style.css", s.stylesheet)
	mux.HandleFunc("GET /", func(w http.ResponseWriter, _ *http.Request) {
		s.fail(w, http.StatusNotFound, "There is no such page.")
	})
	return protect(mux, allowedHosts)
}

// protect applies the rules that hold for every request.
func protect(next http.Handler, allowedHosts []string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'none'; style-src 'self'; form-action 'self'; "+
			"base-uri 'none'; frame-ancestors 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cross-Origin-Opener-Policy", "same-origin")
		h.Set("Cross-Origin-Resource-Policy", "same-origin")
		h.Set("Cache-Control", "no-store")
		if !slices.Contains(allowedHosts, hostname(r.Host)) {
			http.Error(w, "Unexpected Host header. Add this name to ALLOWED_HOSTS to allow it.", http.StatusForbidden)
			return
		}
		if r.Method != http.MethodGet {
			h.Set("Allow", http.MethodGet)
			http.Error(w, "Only GET is supported.", http.StatusMethodNotAllowed)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// hostname strips the port from a Host header and normalises the rest.
func hostname(host string) string {
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	return strings.ToLower(strings.TrimSuffix(host, "."))
}

// view is the data for page.html.
type view struct {
	Title   string
	Total   int
	Query   string
	Sort    store.Sort
	Sorts   []sortOption
	Message string

	Results    []store.Torrent
	Prev, Next string

	Torrent *store.Torrent
	Files   []metadata.File
	Magnet  template.URL
}

type sortOption struct {
	Value store.Sort
	Label string
}

var sorts = []sortOption{
	{store.ByRelevance, "Best match"},
	{store.BySeeders, "Most seeders"},
	{store.ByFirstSeen, "Newest"},
	{store.ByLastSeen, "Recently seen"},
	{store.BySize, "Largest"},
}

func (s *server) search(w http.ResponseWriter, r *http.Request) {
	params := r.URL.Query()
	query := strings.TrimSpace(strings.ToValidUTF8(params.Get("q"), ""))
	v := view{Query: query, Sort: store.Sort(params.Get("sort")), Title: query}
	if !v.Sort.Valid() {
		v.Sort = store.ByRelevance
	}
	if len(query) > maxQueryLen {
		v.Query = ""
		v.Title = ""
		v.Message = "That search is too long."
		s.render(w, http.StatusBadRequest, v)
		return
	}
	page, err := strconv.Atoi(params.Get("page"))
	if err != nil || page < 1 {
		page = 1
	}
	page = min(page, maxPage)

	ctx, cancel := context.WithTimeout(r.Context(), searchTimeout)
	defer cancel()
	// One more than fits, to learn whether there is a next page.
	found, err := s.index.Search(ctx, query, v.Sort, pageSize+1, (page-1)*pageSize)
	var problem store.QueryError
	switch {
	case errors.As(err, &problem):
		v.Message = string(problem)
		s.render(w, http.StatusBadRequest, v)
		return
	case err != nil:
		s.searchFailed(w, ctx, err)
		return
	}

	link := func(page int) string {
		q := url.Values{"page": {strconv.Itoa(page)}}
		if query != "" {
			q.Set("q", query)
			q.Set("sort", string(v.Sort))
		}
		return "/?" + q.Encode()
	}
	if page > 1 {
		v.Prev = link(page - 1)
	}
	if len(found) > pageSize {
		found = found[:pageSize]
		if page < maxPage {
			v.Next = link(page + 1)
		}
	}
	v.Results = found
	if len(found) == 0 {
		switch {
		case page > 1:
			v.Message = "There are no more results."
		case query != "":
			v.Message = "Nothing found."
		default:
			v.Message = "Nothing has been indexed yet."
		}
	}
	s.render(w, http.StatusOK, v)
}

func (s *server) torrent(w http.ResponseWriter, r *http.Request) {
	raw, err := hex.DecodeString(r.PathValue("hash"))
	if err != nil || len(raw) != 20 {
		s.fail(w, http.StatusNotFound, "That is not a valid infohash.")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), searchTimeout)
	defer cancel()
	t, files, err := s.index.Get(ctx, [20]byte(raw))
	if err != nil {
		s.searchFailed(w, ctx, err)
		return
	}
	if t == nil {
		s.fail(w, http.StatusNotFound, "That torrent is not in the index.")
		return
	}
	s.render(w, http.StatusOK, view{
		Title: t.Name, Sort: store.ByRelevance, Torrent: t, Files: files,
		Magnet: magnet(t),
	})
}

// magnet returns a link with every infohash the torrent has, so that both v1
// and v2 clients can use it if possible (BEP 52).
func magnet(t *store.Torrent) template.URL {
	v1 := t.V1
	if t.V1 == nil && t.V2 == nil {
		v1 = t.Hash[:] // stored by an older version; most likely a v1 torrent
	}
	var topics []string
	if v1 != nil {
		topics = append(topics, "xt=urn:btih:"+hex.EncodeToString(v1))
	}
	if t.V2 != nil {
		// A multihash: 0x12 means SHA-256, and 0x20 is its length.
		topics = append(topics, "xt=urn:btmh:1220"+hex.EncodeToString(t.V2))
	}
	// html/template refuses the magnet scheme unless told that the link is
	// safe. It is: the hashes are hex and the name is escaped.
	return template.URL("magnet:?" + strings.Join(topics, "&") + "&dn=" + url.QueryEscape(t.Name))
}

func (s *server) stylesheet(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/css; charset=utf-8")
	w.Write(s.style)
}

func (s *server) searchFailed(w http.ResponseWriter, ctx context.Context, err error) {
	if ctx.Err() != nil {
		s.fail(w, http.StatusServiceUnavailable, "That took too long. Try more specific words.")
		return
	}
	s.log.Error("web: database error", "err", err)
	s.fail(w, http.StatusInternalServerError, "The database could not be read. The log has details.")
}

func (s *server) fail(w http.ResponseWriter, status int, message string) {
	s.render(w, status, view{Sort: store.ByRelevance, Message: message})
}

func (s *server) render(w http.ResponseWriter, status int, v view) {
	v.Total = int(s.index.Len())
	v.Sorts = sorts
	var b bytes.Buffer // so that an error can't leave half a page
	if err := s.page.Execute(&b, v); err != nil {
		s.log.Error("web: rendering failed", "err", err)
		http.Error(w, "The page could not be shown.", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	w.Write(b.Bytes())
}

// Serve answers requests until ctx is cancelled.
func Serve(ctx context.Context, l net.Listener, h http.Handler, log *slog.Logger) error {
	srv := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn), // includes recovered panics
	}
	stopped := make(chan struct{})
	defer context.AfterFunc(ctx, func() {
		defer close(stopped)
		grace, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		srv.Shutdown(grace)
	})()
	err := srv.Serve(l)
	if errors.Is(err, http.ErrServerClosed) {
		<-stopped
		return nil
	}
	return err
}

func formatBytes(n int64) string {
	if n < 1024 {
		return fmt.Sprintf("%d B", n)
	}
	value, unit := float64(n), 0
	for value >= 1024 && unit < 6 {
		value /= 1024
		unit++
	}
	return fmt.Sprintf("%.1f %ciB", value, " KMGTPE"[unit])
}

func formatAge(d time.Duration, t time.Time) string {
	plural := func(n int, unit string) string {
		if n == 1 {
			return "1 " + unit + " ago"
		}
		return fmt.Sprintf("%d %ss ago", n, unit)
	}
	switch {
	case d < time.Minute:
		return "just now"
	case d < time.Hour:
		return plural(int(d.Minutes()), "minute")
	case d < 24*time.Hour:
		return plural(int(d.Hours()), "hour")
	case d < 30*24*time.Hour:
		return plural(int(d.Hours()/24), "day")
	default:
		return t.UTC().Format("2006-01-02")
	}
}

// formatCount writes a number with thousands separators.
func formatCount(n int) string {
	s := strconv.Itoa(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
