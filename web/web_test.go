package web_test

import (
	"encoding/json"
	"io/fs"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim_go/web"
)

var (
	sources = []string{
		"index.html", "app.js", "api.js", "bridge.js", "db.js", "sync.js", "style.css", "sw.js",
		"manifest.webmanifest", "icon.svg", "icon-180.png", "icon-192.png", "icon-512.png",
	}
	buildOutputs = []string{"app.wasm", "wasm_exec.js"}
)

func read(t *testing.T, name string) string {
	t.Helper()
	b, err := fs.ReadFile(web.Static(), name)
	if err != nil {
		t.Fatalf("static file %s: %v", name, err)
	}
	return string(b)
}

func TestStaticHasTheShell(t *testing.T) {
	for _, name := range sources {
		if st, err := fs.Stat(web.Static(), name); err != nil || st.IsDir() || st.Size() == 0 {
			t.Errorf("%s: missing or empty in web.Static() (%v)", name, err)
		}
	}
}

func TestServiceWorkerShell(t *testing.T) {
	sw := read(t, "sw.js")
	if !strings.Contains(sw, "'crdtlist-__VCS_REF__'") {
		t.Error("sw.js does not name its cache crdtlist-__VCS_REF__")
	}
	block := regexp.MustCompile(`(?s)const SHELL = \[(.*?)\];`).FindStringSubmatch(sw)
	if block == nil {
		t.Fatal("sw.js has no SHELL list")
	}
	var got []string
	for _, m := range regexp.MustCompile(`'/([^']+)'`).FindAllStringSubmatch(block[1], -1) {
		got = append(got, m[1])
	}
	want := slices.Concat(sources, buildOutputs)
	want = slices.DeleteFunc(want, func(s string) bool { return s == "sw.js" })
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("SHELL of sw.js = %v, want %v", got, want)
	}
}

func TestServiceWorkerPushesInBackground(t *testing.T) {
	sw := read(t, "sw.js")
	if !regexp.MustCompile(`(?m)^importScripts\('wasm_exec\.js'\);`).MatchString(sw) {
		t.Error("sw.js does not call importScripts('wasm_exec.js') at its top level")
	}
	for _, listener := range []string{"sync", "message"} {
		if !regexp.MustCompile(`(?m)^self\.addEventListener\('` + listener + `',`).MatchString(sw) {
			t.Errorf("sw.js has no top-level %s listener", listener)
		}
	}
	app := read(t, "app.js")
	for _, decl := range []string{"const PUSH_TAG = 'crdtlist-push';", "const LOCK = 'crdtlist';"} {
		if !strings.Contains(sw, decl) || !strings.Contains(app, decl) {
			t.Errorf("sw.js and app.js do not both declare %s", decl)
		}
	}
}

func TestIndexFollowsTheCSP(t *testing.T) {
	html := read(t, "index.html")
	for _, m := range regexp.MustCompile(`(?is)<script\b([^>]*)>(.*?)</script>`).FindAllStringSubmatch(html, -1) {
		if !strings.Contains(m[1], "src=") || strings.TrimSpace(m[2]) != "" {
			t.Errorf("inline script: %s", m[0])
		}
	}
	for _, bad := range []*regexp.Regexp{
		regexp.MustCompile(`(?i)<style\b`),
		regexp.MustCompile(`(?i)\sstyle\s*=`),
		regexp.MustCompile(`(?i)\son[a-z]+\s*=`),
		regexp.MustCompile(`(?i)javascript:`),
	} {
		if loc := bad.FindString(html); loc != "" {
			t.Errorf("index.html has %q, which the CSP blocks", loc)
		}
	}
	known := slices.Concat(sources, buildOutputs)
	for _, m := range regexp.MustCompile(`(?i)\s(?:src|href)\s*=\s*"([^"]*)"`).FindAllStringSubmatch(html, -1) {
		ref := m[1]
		if strings.HasPrefix(ref, "#") {
			continue
		}
		if !strings.HasPrefix(ref, "/") || strings.HasPrefix(ref, "//") || !slices.Contains(known, strings.TrimPrefix(ref, "/")) {
			t.Errorf("index.html refers to %q, not a file of the app", ref)
		}
	}
}

func TestScriptsDoNotEval(t *testing.T) {
	evalLike := regexp.MustCompile(`\beval\s*\(|new\s+Function\s*\(|\bsetTimeout\s*\(\s*['"]`)
	for _, name := range sources {
		if !strings.HasSuffix(name, ".js") {
			continue
		}
		if loc := evalLike.FindString(read(t, name)); loc != "" {
			t.Errorf("%s evaluates a string: %q", name, loc)
		}
	}
}

func TestManifest(t *testing.T) {
	var m struct {
		Name     string `json:"name"`
		StartURL string `json:"start_url"`
		Display  string `json:"display"`
		Icons    []struct {
			Src string `json:"src"`
		} `json:"icons"`
	}
	if err := json.Unmarshal([]byte(read(t, "manifest.webmanifest")), &m); err != nil {
		t.Fatalf("manifest.webmanifest: %v", err)
	}
	if m.Name == "" || m.StartURL != "/" || m.Display != "standalone" || len(m.Icons) == 0 {
		t.Errorf("manifest = %+v, want a name, start_url /, display standalone and icons", m)
	}
	for _, icon := range m.Icons {
		if !slices.Contains(sources, strings.TrimPrefix(icon.Src, "/")) {
			t.Errorf("manifest icon %q is not a file of the app", icon.Src)
		}
	}
}
