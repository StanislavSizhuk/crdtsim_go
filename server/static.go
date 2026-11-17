package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"net/http"
	"path"
	"strings"
	"time"
)

// commitToken in sw.js becomes Config.Commit, so every release names a new
// Service Worker cache (tech.md §22.8, §22.10).
const commitToken = "__VCS_REF__"

// staticTypes are the content types of the app's files (§22.8 v30). The
// distroless image has no /etc/mime.types, so the server sets them itself.
var staticTypes = map[string]string{
	".html":        "text/html; charset=utf-8",
	".js":          "text/javascript; charset=utf-8",
	".css":         "text/css; charset=utf-8",
	".wasm":        "application/wasm",
	".webmanifest": "application/manifest+json",
	".png":         "image/png",
	".svg":         "image/svg+xml",
}

// staticFile is one file of the app, read once at startup.
type staticFile struct {
	body  []byte
	ctype string
	etag  string
}

// loadStatic reads every regular file of fsys under its URL path, with the
// commit in sw.js and a strong ETag of the served bytes.
func loadStatic(fsys fs.FS, commit string) (map[string]staticFile, error) {
	files := map[string]staticFile{}
	err := fs.WalkDir(fsys, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		body, err := fs.ReadFile(fsys, name)
		if err != nil {
			return err
		}
		if name == "sw.js" {
			body = bytes.ReplaceAll(body, []byte(commitToken), []byte(commit))
		}
		ctype, ok := staticTypes[path.Ext(name)]
		if !ok {
			ctype = "application/octet-stream"
		}
		sum := sha256.Sum256(body)
		files["/"+name] = staticFile{body: body, ctype: ctype, etag: `"` + hex.EncodeToString(sum[:]) + `"`}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if _, ok := files["/index.html"]; !ok {
		return nil, fmt.Errorf("no index.html")
	}
	return files, nil
}

// static serves the app (§22.8 v30): a file of web.Static() by its path,
// index.html for any other path, so the app's own paths load it. The
// routes of /api/, /ws/ and /healthz are more specific and win. Every
// answer must be revalidated, so a release reaches the browser at once;
// the Service Worker keeps the copies for offline use.
func (s *Server) static(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	f, ok := s.files[r.URL.Path]
	if !ok || strings.HasSuffix(r.URL.Path, "/") {
		f = s.files["/index.html"]
	}
	h := w.Header()
	h.Set("Content-Type", f.ctype)
	h.Set("Cache-Control", "no-cache")
	h.Set("ETag", f.etag)
	http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(f.body))
}
