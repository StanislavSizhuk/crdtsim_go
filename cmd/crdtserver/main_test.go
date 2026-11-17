package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/server"
	"github.com/StanislavSizhuk/crdtsim/server/store"
)

// mapEnv is a lookupFunc over a map, so tests never touch the process
// environment.
func mapEnv(m map[string]string) lookupFunc {
	return func(name string) (string, bool) {
		v, ok := m[name]
		return v, ok
	}
}

func writeFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "db_password")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func runCmd(t *testing.T, env map[string]string, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), args, mapEnv(env), strings.NewReader(""), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestVersion(t *testing.T) {
	code, out, _ := runCmd(t, nil, "version")
	if code != exitOK {
		t.Fatalf("exit %d, want 0", code)
	}
	want := "crdtserver commit=" + commit + " go=" + runtime.Version() + " platform=" + runtime.GOOS + "/" + runtime.GOARCH + "\n"
	if out != want {
		t.Fatalf("output %q, want %q", out, want)
	}
}

func TestUsageExitCodes(t *testing.T) {
	tests := []struct {
		args []string
		want int
	}{
		{nil, exitConfig},
		{[]string{"nope"}, exitConfig},
		{[]string{"version", "extra"}, exitConfig},
		{[]string{"serve", "-x"}, exitConfig},
		{[]string{"rotate-epochs", "-all"}, exitConfig},
		{[]string{"help"}, exitOK},
	}
	for _, tt := range tests {
		if code, _, _ := runCmd(t, nil, tt.args...); code != tt.want {
			t.Errorf("crdtserver %q: exit %d, want %d", tt.args, code, tt.want)
		}
	}
}

func TestLoadConfigDefaults(t *testing.T) {
	pw := writeFile(t, "s3cret+/=\n")
	env := mapEnv(map[string]string{"DB_PASSWORD_FILE": pw, "PUBLIC_ORIGIN": "https://Lists.Example.org/"})
	db, err := loadDBConfig(env)
	if err != nil {
		t.Fatal(err)
	}
	if want := (store.Config{Host: "db", Database: "crdt", User: "crdt", Password: "s3cret+/="}); db != want {
		t.Fatalf("db config %+v, want %+v", db, want)
	}
	sc, err := loadServeConfig(env)
	if err != nil {
		t.Fatal(err)
	}
	want := server.Config{
		ListenAddr: ":8080", PublicOrigin: "https://lists.example.org",
		SessionDays: 30, MaxPageBytes: 4194304, LogKeepBytes: 1048576, LogKeepDays: 30,
	}
	if sc != want {
		t.Fatalf("serve config %+v, want %+v", sc, want)
	}
}

func TestLoadConfigOverrides(t *testing.T) {
	env := mapEnv(map[string]string{
		"DB_HOST": "pg", "DB_NAME": "lists", "DB_USER": "app",
		"DB_PASSWORD_FILE": writeFile(t, "pw\r\n"),
		"LISTEN_ADDR":      "127.0.0.1:9000", "PUBLIC_ORIGIN": "https://[::1]:8443",
		"SESSION_DAYS": "7", "MAX_PAGE_BYTES": "1000", "LOG_KEEP_BYTES": "10", "LOG_KEEP_DAYS": "2",
	})
	db, err := loadDBConfig(env)
	if err != nil {
		t.Fatal(err)
	}
	if want := (store.Config{Host: "pg", Database: "lists", User: "app", Password: "pw"}); db != want {
		t.Fatalf("db config %+v, want %+v", db, want)
	}
	sc, err := loadServeConfig(env)
	if err != nil {
		t.Fatal(err)
	}
	want := server.Config{
		ListenAddr: "127.0.0.1:9000", PublicOrigin: "https://[::1]:8443",
		SessionDays: 7, MaxPageBytes: 1000, LogKeepBytes: 10, LogKeepDays: 2,
	}
	if sc != want {
		t.Fatalf("serve config %+v, want %+v", sc, want)
	}
}

// TestInvalidConfig: every invalid or missing value exits with 2 and a
// message naming the variable (tech.md §22.4), and no secret is printed.
func TestInvalidConfig(t *testing.T) {
	const secret = "pw-9d2e"
	good := func() map[string]string {
		return map[string]string{
			"DB_PASSWORD_FILE": writeFile(t, secret+"\n"),
			"PUBLIC_ORIGIN":    "https://lists.example.org",
		}
	}
	tests := []struct {
		name  string
		cmd   string
		key   string
		value string // "" with unset deletes the key
		unset bool
	}{
		{"origin missing", "serve", "PUBLIC_ORIGIN", "", true},
		{"origin empty", "serve", "PUBLIC_ORIGIN", "", false},
		{"origin http", "serve", "PUBLIC_ORIGIN", "http://lists.example.org", false},
		{"origin with path", "serve", "PUBLIC_ORIGIN", "https://lists.example.org/app", false},
		{"origin with query", "serve", "PUBLIC_ORIGIN", "https://lists.example.org?x=1", false},
		{"origin with user", "serve", "PUBLIC_ORIGIN", "https://u@lists.example.org", false},
		{"origin no host", "serve", "PUBLIC_ORIGIN", "https://", false},
		{"origin bad port", "serve", "PUBLIC_ORIGIN", "https://lists.example.org:70000", false},
		{"origin empty port", "serve", "PUBLIC_ORIGIN", "https://lists.example.org:", false},
		{"listen no port", "serve", "LISTEN_ADDR", "localhost", false},
		{"listen bad port", "serve", "LISTEN_ADDR", ":http", false},
		{"listen empty", "serve", "LISTEN_ADDR", "", false},
		{"session days zero", "serve", "SESSION_DAYS", "0", false},
		{"session days too many", "serve", "SESSION_DAYS", "3651", false},
		{"session days text", "serve", "SESSION_DAYS", "thirty", false},
		{"max page bytes negative", "serve", "MAX_PAGE_BYTES", "-1", false},
		{"log keep bytes zero", "serve", "LOG_KEEP_BYTES", "0", false},
		{"log keep days fraction", "serve", "LOG_KEEP_DAYS", "1.5", false},
		{"db host empty", "serve", "DB_HOST", "", false},
		{"db name empty", "migrate", "DB_NAME", "", false},
		{"db user empty", "migrate", "DB_USER", "", false},
		{"password file missing", "migrate", "DB_PASSWORD_FILE", "/nonexistent/db_password", false},
		{"password file empty", "migrate", "DB_PASSWORD_FILE", "\n", false},
		{"password file two lines", "migrate", "DB_PASSWORD_FILE", secret + "\nmore\n", false},
		{"rotate: db host empty", "rotate-epochs", "DB_HOST", "", false},
		{"rotate: password file missing", "rotate-epochs", "DB_PASSWORD_FILE", "/nonexistent/db_password", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := good()
			switch {
			case tt.unset:
				delete(env, tt.key)
			case tt.key == "DB_PASSWORD_FILE" && !strings.HasPrefix(tt.value, "/"):
				env[tt.key] = writeFile(t, tt.value)
			default:
				env[tt.key] = tt.value
			}
			code, out, errOut := runCmd(t, env, tt.cmd)
			if code != exitConfig {
				t.Fatalf("exit %d, want %d; stderr %q", code, exitConfig, errOut)
			}
			if !strings.Contains(errOut, tt.key) {
				t.Fatalf("stderr %q does not name %s", errOut, tt.key)
			}
			if strings.Contains(out+errOut, secret) {
				t.Fatalf("output reveals the password: %q %q", out, errOut)
			}
		})
	}
}

// TestUnreachableDatabase: serve, migrate and rotate-epochs exit with 1
// when the database does not answer, and the logs never carry the password.
func TestUnreachableDatabase(t *testing.T) {
	const secret = "pw-77ab"
	env := map[string]string{
		// Nothing listens on port 5432 of the loopback in the test container,
		// so the connection is refused at once.
		"DB_HOST":          "127.0.0.1",
		"DB_PASSWORD_FILE": writeFile(t, secret),
		"PUBLIC_ORIGIN":    "https://lists.example.org",
		"LISTEN_ADDR":      "127.0.0.1:0",
	}
	for _, cmd := range []string{"migrate", "serve", "rotate-epochs"} {
		code, out, errOut := runCmd(t, env, cmd)
		if code != exitRuntime {
			t.Errorf("%s: exit %d, want %d; stdout %q stderr %q", cmd, code, exitRuntime, out, errOut)
		}
		if !strings.Contains(out, `"level":"ERROR"`) {
			t.Errorf("%s: stdout %q has no JSON error log", cmd, out)
		}
		if strings.Contains(out+errOut, secret) {
			t.Errorf("%s: output reveals the password", cmd)
		}
	}
}

func TestCheckHealth(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusOK)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(int(status.Load()))
	}))
	defer ts.Close()
	var stderr bytes.Buffer
	if code := checkHealth(context.Background(), ts.URL+"/healthz", &stderr); code != exitOK {
		t.Fatalf("200: exit %d, want 0; stderr %q", code, stderr.String())
	}
	status.Store(http.StatusServiceUnavailable)
	if code := checkHealth(context.Background(), ts.URL+"/healthz", &stderr); code != exitRuntime {
		t.Fatalf("503: exit %d, want 1", code)
	}
	url := ts.URL + "/healthz"
	ts.Close()
	if code := checkHealth(context.Background(), url, &stderr); code != exitRuntime {
		t.Fatalf("no server: exit %d, want 1", code)
	}
}
