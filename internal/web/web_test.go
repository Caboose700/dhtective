package web

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"dhtective/internal/metadata"
	"dhtective/internal/store"
)

// fakeIndex holds count torrents, or fails with err.
type fakeIndex struct {
	count   int
	name    string
	v1, v2  []byte
	err     error
	queries []string
}

func (f *fakeIndex) Search(_ context.Context, query string, sort store.Sort, limit, offset int) ([]store.Torrent, error) {
	f.queries = append(f.queries, fmt.Sprintf("%s|%s|%d|%d", query, sort, limit, offset))
	if f.err != nil {
		return nil, f.err
	}
	var found []store.Torrent
	for i := offset; i < f.count && len(found) < limit; i++ {
		found = append(found, store.Torrent{Hash: [20]byte{0xab}, Name: f.name, Size: 2048, FileCount: 1234,
			FirstSeen: time.Now().Add(-3 * time.Hour), LastSeen: time.Now(), Seeders: -1, V1: f.v1, V2: f.v2})
	}
	return found, nil
}

func (f *fakeIndex) Get(_ context.Context, hash []byte) (*store.Torrent, []metadata.File, error) {
	known := [20]byte{0xab}
	if !bytes.Equal(hash, known[:]) && !bytes.Equal(hash, f.v1) && !bytes.Equal(hash, f.v2) {
		return nil, nil, f.err
	}
	return &store.Torrent{Hash: known, Name: f.name, FileCount: 2, Seeders: 7, V1: f.v1, V2: f.v2},
		[]metadata.File{{Path: f.name, Size: 1}}, f.err
}

func (f *fakeIndex) Len() int64 { return int64(f.count) }

func do(index Index, method, target, host string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, target, nil)
	r.Host = host
	w := httptest.NewRecorder()
	Handler(index, []string{"localhost", "127.0.0.1"}, slog.New(slog.DiscardHandler)).ServeHTTP(w, r)
	return w
}

func get(index Index, target string) *httptest.ResponseRecorder {
	return do(index, "GET", target, "localhost:8075")
}

func TestHosts(t *testing.T) {
	for host, want := range map[string]int{
		"localhost": 200, "localhost:8075": 200, "LOCALHOST.:80": 200, "127.0.0.1:8075": 200,
		"": 403, "evil.example": 403, "localhost.evil.example": 403, "127.0.0.2": 403,
		"evil.example:8075": 403, "[::1]:8075": 403, "localhost@evil.example": 403,
	} {
		if got := do(&fakeIndex{}, "GET", "/", host).Code; got != want {
			t.Errorf("Host %q: status %d, want %d", host, got, want)
		}
	}
}

func TestOnlyGet(t *testing.T) {
	for _, method := range []string{"HEAD", "POST", "PUT", "DELETE", "OPTIONS", "PATCH"} {
		if got := do(&fakeIndex{}, method, "/", "localhost").Code; got != 405 {
			t.Errorf("%s: status %d", method, got)
		}
	}
}

func TestHeaders(t *testing.T) {
	for _, target := range []string{"/", "/style.css", "/nope", "/torrent/zz"} {
		h := get(&fakeIndex{}, target).Header()
		csp := h.Get("Content-Security-Policy")
		if !strings.Contains(csp, "default-src 'none'") || strings.Contains(csp, "unsafe") {
			t.Errorf("%s: CSP %q", target, csp)
		}
		if h.Get("X-Content-Type-Options") != "nosniff" {
			t.Errorf("%s: sniffing is allowed", target)
		}
		for name := range h {
			if strings.HasPrefix(name, "Access-Control-") {
				t.Errorf("%s: CORS header %s", target, name)
			}
		}
	}
}

func TestHostileNamesAreEscaped(t *testing.T) {
	index := &fakeIndex{count: 1, name: `"><script>alert(1)</script>&x=javascript:`}
	hash := "ab" + strings.Repeat("00", 19)
	for _, target := range []string{"/", "/torrent/" + hash, "/?q=%22%3E%3Cscript%3Ealert(1)%3C/script%3E"} {
		w := get(index, target)
		body := w.Body.String()
		if w.Code != 200 || strings.Contains(body, "<script") {
			t.Errorf("%s: status %d, or a script got through:\n%s", target, w.Code, body)
		}
	}
	body := get(index, "/torrent/"+hash).Body.String()
	want := `href="magnet:?xt=urn:btih:` + hash + `&amp;dn=%22%3E%3Cscript%3Ealert%281%29%3C%2Fscript%3E%26x%3Djavascript%3A"`
	if !strings.Contains(body, want) {
		t.Errorf("magnet link missing or wrong:\n%s", body)
	}
}

func TestMagnet(t *testing.T) {
	v1, v2 := bytes.Repeat([]byte{0x11}, 20), bytes.Repeat([]byte{0x22}, 32)
	btih, btmh := "xt=urn:btih:"+strings.Repeat("11", 20), "xt=urn:btmh:1220"+strings.Repeat("22", 32)
	for name, c := range map[string]struct {
		v1, v2 []byte
		want   string
	}{
		"v1":      {v1, nil, btih},
		"v2":      {nil, v2, btmh},
		"hybrid":  {v1, v2, btih + "&" + btmh},
		"unknown": {nil, nil, "xt=urn:btih:ab" + strings.Repeat("00", 19)},
	} {
		got := magnet(&store.Torrent{Hash: [20]byte{0xab}, Name: "a b", V1: c.v1, V2: c.v2})
		if want := "magnet:?" + c.want + "&dn=a+b"; string(got) != want {
			t.Errorf("%s: %s, want %s", name, got, want)
		}
	}
}

func TestInfohashes(t *testing.T) {
	v1, v2 := bytes.Repeat([]byte{0x11}, 20), bytes.Repeat([]byte{0x22}, 32)
	hex1, hex2, short := strings.Repeat("11", 20), strings.Repeat("22", 32), "ab"+strings.Repeat("00", 19)
	const label1, label2 = "<dt>Infohash (v1)</dt><dd><code>", "<dt>Infohash (v2)</dt><dd><code>"
	for name, c := range map[string]struct {
		v1, v2  []byte
		link    string
		targets []string
		shown   []string
		hidden  []string
	}{
		"v1":     {v1, nil, hex1, []string{hex1}, []string{label1 + hex1 + "<"}, []string{label2, short}},
		"v2":     {nil, v2, hex2, []string{hex2, short}, []string{label2 + hex2 + "<"}, []string{label1, short}},
		"hybrid": {v1, v2, hex1, []string{hex1, hex2}, []string{label1 + hex1 + "<", label2 + hex2 + "<"}, []string{short}},
		"old":    {nil, nil, short, []string{short}, []string{"<dt>Infohash</dt><dd><code>" + short + "<"}, []string{label1, label2}},
	} {
		index := &fakeIndex{count: 1, name: "x", v1: c.v1, v2: c.v2}
		if body := get(index, "/").Body.String(); !strings.Contains(body, `href="/torrent/`+c.link+`"`) {
			t.Errorf("%s: wrong link in the results:\n%s", name, body)
		}
		for _, target := range c.targets {
			w := get(index, "/torrent/"+target)
			body := w.Body.String()
			if w.Code != 200 {
				t.Errorf("%s: status %d for %s", name, w.Code, target)
			}
			for _, want := range c.shown {
				if !strings.Contains(body, want) {
					t.Errorf("%s: missing %q:\n%s", name, want, body)
				}
			}
			for _, not := range c.hidden {
				if strings.Contains(body, not) {
					t.Errorf("%s: unexpected %q:\n%s", name, not, body)
				}
			}
		}
	}
}

func TestSearchPage(t *testing.T) {
	index := &fakeIndex{count: 120, name: "Debian"}
	body := get(index, "/?q=debian+iso&sort=seeders&page=2").Body.String()
	if got := index.queries[0]; got != "debian iso|seeders|51|50" {
		t.Errorf("searched for %q", got)
	}
	for _, want := range []string{
		"<title>debian iso – dhtective</title>", `value="debian iso"`, `value="seeders" selected`,
		"2.0 KiB", "1,234", "3 hours ago", "120 torrents indexed",
		`href="/?page=1&amp;q=debian&#43;iso&amp;sort=seeders"`, `href="/?page=3&amp;q=debian&#43;iso&amp;sort=seeders"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q", want)
		}
	}
	if strings.Count(body, "<tr>") != pageSize+1 {
		t.Errorf("%d rows", strings.Count(body, "<tr>"))
	}
	if body := get(index, "/?page=3").Body.String(); strings.Contains(body, `rel="next"`) {
		t.Error("the last page links to another")
	}
}

func TestOddParameters(t *testing.T) {
	for target, want := range map[string]string{
		"/?page=-1":                      "|relevance|51|0",
		"/?page=x&sort=evil":             "|relevance|51|0",
		"/?page=99999999999999999999999": "|relevance|51|0",
		"/?page=999999":                  fmt.Sprintf("|relevance|51|%d", (maxPage-1)*pageSize),
		"/?q=%ff%fe":                     "|relevance|51|0",
	} {
		index := &fakeIndex{}
		if w := get(index, target); w.Code != 200 || index.queries[0] != want {
			t.Errorf("%s: status %d, searched for %q", target, w.Code, index.queries)
		}
	}
}

func TestFailures(t *testing.T) {
	hash := strings.Repeat("cd", 20)
	for name, c := range map[string]struct {
		index  *fakeIndex
		target string
		status int
		text   string
	}{
		"too long":       {&fakeIndex{}, "/?q=" + strings.Repeat("x", maxQueryLen+1), 400, "too long"},
		"bad query":      {&fakeIndex{err: store.QueryError("Type a word.")}, "/?q=-x", 400, "Type a word."},
		"database":       {&fakeIndex{err: errors.New("secret path")}, "/", 500, "could not be read"},
		"nothing":        {&fakeIndex{}, "/?q=x", 200, "Nothing found."},
		"empty index":    {&fakeIndex{}, "/", 200, "Nothing has been indexed yet."},
		"unknown page":   {&fakeIndex{}, "/debug/vars", 404, "no such page"},
		"bad hash":       {&fakeIndex{}, "/torrent/abc", 404, "not a valid infohash"},
		"unknown hash":   {&fakeIndex{}, "/torrent/" + hash, 404, "not in the index"},
		"database (get)": {&fakeIndex{err: errors.New("secret path")}, "/torrent/" + hash, 500, "could not be read"},
	} {
		w := get(c.index, c.target)
		body := w.Body.String()
		if w.Code != c.status || !strings.Contains(body, c.text) || strings.Contains(body, "secret") {
			t.Errorf("%s: status %d\n%s", name, w.Code, body)
		}
	}
}

func TestServeStops(t *testing.T) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	log := slog.New(slog.DiscardHandler)
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, l, Handler(&fakeIndex{}, []string{"127.0.0.1"}, log), log) }()

	resp, err := http.Get("http://" + l.Addr().String() + "/")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Errorf("status %d", resp.StatusCode)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Error("the server did not stop")
	}
}

func TestFormat(t *testing.T) {
	for n, want := range map[int64]string{0: "0 B", 1023: "1023 B", 1536: "1.5 KiB", 1 << 40: "1.0 TiB", 1<<63 - 1: "8.0 EiB"} {
		if got := formatBytes(n); got != want {
			t.Errorf("formatBytes(%d) = %q, want %q", n, got, want)
		}
	}
	for n, want := range map[int]string{0: "0", 999: "999", 1000: "1,000", 1234567: "1,234,567"} {
		if got := formatCount(n); got != want {
			t.Errorf("formatCount(%d) = %q, want %q", n, got, want)
		}
	}
	at := time.Unix(0, 0)
	for d, want := range map[time.Duration]string{
		-time.Hour: "just now", time.Minute: "1 minute ago", 5 * time.Hour: "5 hours ago",
		50 * time.Hour: "2 days ago", 1000 * time.Hour: "1970-01-01",
	} {
		if got := formatAge(d, at); got != want {
			t.Errorf("formatAge(%v) = %q, want %q", d, got, want)
		}
	}
}
