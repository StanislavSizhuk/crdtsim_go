// Package web holds the static files of the shared lists web app (tech.md
// §22.10): the screens in plain HTML, CSS and JavaScript modules, the
// Service Worker, the manifest and the icons. make in-web adds app.wasm and
// wasm_exec.js, the build outputs of cmd/listwasm, before the server image
// is built, so one server binary carries the whole app (§22.2).
package web

import (
	"embed"
	"io/fs"
)

// files is read-only: embed.FS has no way to change its content.
//
//go:embed static
var files embed.FS

// Static returns the static files with index.html at the root. Without a
// make in-web run, app.wasm and wasm_exec.js are missing; the rest is there.
func Static() fs.FS {
	sub, err := fs.Sub(files, "static")
	if err != nil {
		// fs.Sub fails only for an invalid directory name, a constant here.
		panic("web: " + err.Error())
	}
	return sub
}
