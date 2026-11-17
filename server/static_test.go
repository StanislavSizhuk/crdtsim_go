package server

import (
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/StanislavSizhuk/crdtsim/web"
)

func etagOf(b []byte) string {
	sum := sha256.Sum256(b)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func webFile(t *testing.T, name string) []byte {
	t.Helper()
	b, err := fs.ReadFile(web.Static(), name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The static files of tech.md §22.8 (v30): each file with its type,
// no-cache and the SHA-256 ETag; index.html for every other path; 405 for
// other methods; the routes of /api/, /ws/ and /healthz untouched.
func TestStaticFiles(t *testing.T) {
	const commit = "abc1234"
	s := New(Config{PublicOrigin: testOrigin, Commit: commit}, &fakeDB{}, quietLog())
	index := webFile(t, "index.html")
	sw := strings.ReplaceAll(string(webFile(t, "sw.js")), "__VCS_REF__", commit)
	tests := []struct {
		name, method, path string
		header             map[string]string
		code               int
		ctype              string
		body               string // "" = do not compare
		static             bool   // carries no-cache and the ETag of body
	}{
		{"root", "GET", "/", nil, 200, "text/html; charset=utf-8", string(index), true},
		{"index", "GET", "/index.html", nil, 200, "text/html; charset=utf-8", string(index), true},
		{"module", "GET", "/app.js", nil, 200, "text/javascript; charset=utf-8", string(webFile(t, "app.js")), true},
		{"style", "GET", "/style.css", nil, 200, "text/css; charset=utf-8", string(webFile(t, "style.css")), true},
		{"manifest", "GET", "/manifest.webmanifest", nil, 200, "application/manifest+json", string(webFile(t, "manifest.webmanifest")), true},
		{"png icon", "GET", "/icon-192.png", nil, 200, "image/png", string(webFile(t, "icon-192.png")), true},
		{"svg icon", "GET", "/icon.svg", nil, 200, "image/svg+xml", string(webFile(t, "icon.svg")), true},
		{"service worker with the commit", "GET", "/sw.js", nil, 200, "text/javascript; charset=utf-8", sw, true},
		{"app path", "GET", "/p/5", nil, 200, "text/html; charset=utf-8", string(index), true},
		{"unknown file", "GET", "/no/such/file.js", nil, 200, "text/html; charset=utf-8", string(index), true},
		{"directory path", "GET", "/p/", nil, 200, "text/html; charset=utf-8", string(index), true},
		{"head", "HEAD", "/app.js", nil, 200, "text/javascript; charset=utf-8", "", true},
		{"post", "POST", "/app.js", map[string]string{"Origin": testOrigin}, 405, "", "", false},
		{"delete", "DELETE", "/", nil, 405, "", "", false},
		{"api stays api", "GET", "/api/nope", nil, 404, "application/json", "{\"error\":\"not_found\"}\n", false},
		{"ws stays ws", "GET", "/ws/nope", map[string]string{"Origin": testOrigin}, 404, "application/json", "{\"error\":\"not_found\"}\n", false},
		{"healthz stays healthz", "GET", "/healthz", nil, 200, "text/plain; charset=utf-8", "ok", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, nil)
			for k, v := range tt.header {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			s.ServeHTTP(rec, req)
			if rec.Code != tt.code {
				t.Fatalf("status = %d, want %d", rec.Code, tt.code)
			}
			if tt.ctype != "" && rec.Header().Get("Content-Type") != tt.ctype {
				t.Errorf("Content-Type = %q, want %q", rec.Header().Get("Content-Type"), tt.ctype)
			}
			if tt.body != "" && rec.Body.String() != tt.body {
				t.Errorf("body = %.80q…, want %.80q…", rec.Body.String(), tt.body)
			}
			if tt.method == "HEAD" && rec.Body.Len() != 0 {
				t.Errorf("HEAD has a body of %d bytes", rec.Body.Len())
			}
			if tt.code == 405 && rec.Header().Get("Allow") != "GET, HEAD" {
				t.Errorf("Allow = %q, want GET, HEAD", rec.Header().Get("Allow"))
			}
			if !tt.static {
				return
			}
			if cc := rec.Header().Get("Cache-Control"); cc != "no-cache" {
				t.Errorf("Cache-Control = %q, want no-cache", cc)
			}
			if tt.body != "" && rec.Header().Get("ETag") != etagOf([]byte(tt.body)) {
				t.Errorf("ETag = %q, want the SHA-256 of the body", rec.Header().Get("ETag"))
			}
		})
	}
}

// A request with the current ETag gets 304 without a body; a stale one the
// file. sw.js of another commit has another ETag, so a release is seen.
func TestStaticRevalidation(t *testing.T) {
	s := New(Config{Commit: "abc1234"}, &fakeDB{}, quietLog())
	get := func(srv *Server, path, etag string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", path, nil)
		if etag != "" {
			req.Header.Set("If-None-Match", etag)
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}
	first := get(s, "/sw.js", "")
	tag := first.Header().Get("ETag")
	if rec := get(s, "/sw.js", tag); rec.Code != http.StatusNotModified || rec.Body.Len() != 0 {
		t.Fatalf("If-None-Match with the ETag: %d with %d bytes, want 304 without a body", rec.Code, rec.Body.Len())
	}
	if rec := get(s, "/sw.js", `"stale"`); rec.Code != http.StatusOK || rec.Body.String() != first.Body.String() {
		t.Fatalf("a stale ETag: %d, want 200 with the file", rec.Code)
	}
	next := New(Config{Commit: "def5678"}, &fakeDB{}, quietLog())
	if rec := get(next, "/sw.js", tag); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "crdtlist-def5678") {
		t.Fatalf("sw.js of a new release with the old ETag: %d, want 200 with the new cache name", rec.Code)
	}
}

// loadStatic types every file of the app by its extension, puts the commit
// into sw.js only and requires index.html.
func TestLoadStatic(t *testing.T) {
	fsys := fstest.MapFS{
		"index.html":  {Data: []byte("<!doctype html>__VCS_REF__")},
		"sw.js":       {Data: []byte("const CACHE = 'crdtlist-__VCS_REF__';")},
		"app.wasm":    {Data: []byte{0, 'a', 's', 'm'}},
		"icons/x.png": {Data: []byte("png")},
		"notes.txt":   {Data: []byte("?")},
	}
	files, err := loadStatic(fsys, "c0ffee1")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"/index.html":  "text/html; charset=utf-8",
		"/sw.js":       "text/javascript; charset=utf-8",
		"/app.wasm":    "application/wasm",
		"/icons/x.png": "image/png",
		"/notes.txt":   "application/octet-stream",
	}
	if len(files) != len(want) {
		t.Fatalf("loaded %d files, want %d", len(files), len(want))
	}
	for p, ctype := range want {
		if files[p].ctype != ctype {
			t.Errorf("%s: type %q, want %q", p, files[p].ctype, ctype)
		}
	}
	if got := string(files["/sw.js"].body); got != "const CACHE = 'crdtlist-c0ffee1';" {
		t.Errorf("sw.js = %q, want the commit in the cache name", got)
	}
	if got := string(files["/index.html"].body); !strings.Contains(got, "__VCS_REF__") {
		t.Errorf("index.html = %q: only sw.js gets the commit", got)
	}
	delete(fsys, "index.html")
	if _, err := loadStatic(fsys, "c"); err == nil {
		t.Error("loadStatic without index.html succeeded")
	}
}
