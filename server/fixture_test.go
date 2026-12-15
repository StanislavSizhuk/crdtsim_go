package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/StanislavSizhuk/crdtsim_go/repl/hub"
	"github.com/StanislavSizhuk/crdtsim_go/server/store"
)

const (
	testOrigin   = "https://lists.example.org"
	testPassword = "correct horse battery"
	testDays     = 30
)

var testConfig = Config{PublicOrigin: testOrigin, SessionDays: testDays,
	MaxPageBytes: 4 << 20, LogKeepBytes: 1 << 20, LogKeepDays: 30}

var bottomState = hub.NewPage(1, hub.Limits{}).Snapshot().State

var testHash = sync.OnceValue(func() string {
	h, err := HashPassword(testPassword)
	if err != nil {
		panic(err)
	}
	return h
})

const (
	roleAnon     = "anonymous"
	roleNoGrant  = "no grant"
	roleRead     = "read"
	roleEdit     = "edit"
	roleAdmin    = "admin"
	roleDisabled = "disabled"
)

var roles = []string{roleAnon, roleNoGrant, roleRead, roleEdit, roleAdmin, roleDisabled}

var roleLogin = map[string]string{
	roleNoGrant:  "alice",
	roleRead:     "bob",
	roleEdit:     "carol",
	roleAdmin:    "root",
	roleDisabled: "dave",
}

type fixture struct {
	t       *testing.T
	db      *memDB
	srv     *Server
	clock   time.Time
	ids     map[string]int64
	cookies map[string]*http.Cookie
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		t:       t,
		db:      newMemDB(),
		clock:   time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC),
		ids:     make(map[string]int64),
		cookies: make(map[string]*http.Cookie),
	}
	f.srv = New(testConfig, f.db, quietLog())
	f.srv.now = func() time.Time { return f.clock }
	ctx := t.Context()
	for _, login := range []string{"root", "alice", "bob", "carol", "dave"} {
		id, err := f.db.CreateUser(ctx, login, testHash(), login == "root")
		if err != nil {
			t.Fatal(err)
		}
		f.ids[login] = id
	}
	dave := f.db.users[f.ids["dave"]]
	dave.Disabled = true
	f.db.users[dave.ID] = dave
	for _, title := range []string{"Shopping", "Other"} {
		if _, err := f.db.CreatePage(ctx, title, 1, bottomState); err != nil {
			t.Fatal(err)
		}
	}
	for login, access := range map[string]string{"bob": accessRead, "carol": accessEdit, "dave": accessEdit} {
		if err := f.db.SetGrant(ctx, 1, f.ids[login], access); err != nil {
			t.Fatal(err)
		}
	}
	for i, role := range roles[1:] {
		f.cookies[role] = f.session(f.ids[roleLogin[role]], byte(i+1))
	}
	return f
}

func (f *fixture) session(user int64, b byte) *http.Cookie {
	f.t.Helper()
	token := bytes.Repeat([]byte{b}, sessionTokenLen)
	h := sha256.Sum256(token)
	if err := f.db.CreateSession(f.t.Context(), h[:], user, f.clock, f.clock.Add(testDays*24*time.Hour)); err != nil {
		f.t.Fatal(err)
	}
	return &http.Cookie{Name: sessionCookie, Value: base64.RawURLEncoding.EncodeToString(token)}
}

func request(method, path, body string, mods ...func(*http.Request)) *http.Request {
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	r := httptest.NewRequest(method, path, rd)
	if method != http.MethodGet && method != http.MethodHead {
		r.Header.Set("Origin", testOrigin)
		r.Header.Set("Content-Type", "application/json")
	}
	for _, m := range mods {
		m(r)
	}
	return r
}

func withCookie(c *http.Cookie) func(*http.Request) {
	return func(r *http.Request) {
		if c != nil {
			r.AddCookie(c)
		}
	}
}

func withHeader(name, value string) func(*http.Request) {
	return func(r *http.Request) {
		if value == "" {
			r.Header.Del(name)
		} else {
			r.Header.Set(name, value)
		}
	}
}

func (f *fixture) serve(r *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	f.srv.ServeHTTP(rec, r)
	return rec
}

func (f *fixture) as(role, method, path, body string, mods ...func(*http.Request)) *httptest.ResponseRecorder {
	return f.serve(request(method, path, body, append([]func(*http.Request){withCookie(f.cookies[role])}, mods...)...))
}

func (f *fixture) with(c *http.Cookie, method, path, body string) *httptest.ResponseRecorder {
	return f.serve(request(method, path, body, withCookie(c)))
}

func (f *fixture) login(login, password string, mods ...func(*http.Request)) (*httptest.ResponseRecorder, *http.Cookie) {
	body, _ := json.Marshal(map[string]string{"login": login, "password": password})
	rec := f.serve(request(http.MethodPost, "/api/login", string(body), mods...))
	for _, c := range rec.Result().Cookies() {
		if c.Name == sessionCookie && c.Value != "" {
			return rec, &http.Cookie{Name: sessionCookie, Value: c.Value}
		}
	}
	return rec, nil
}

func wantStatus(t *testing.T, rec *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status %d, want %d; body %s", rec.Code, status, rec.Body.String())
	}
	if code == "" {
		return
	}
	var e struct{ Error string }
	if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil || e.Error != code {
		t.Fatalf("body %q, want error %q", rec.Body.String(), code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type %q, want application/json", ct)
	}
}

func errorCode(status int) string {
	switch status {
	case http.StatusUnauthorized:
		return codeUnauthorized
	case http.StatusForbidden:
		return codeForbidden
	}
	return ""
}

func decodeJSON[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("body %q: %v", rec.Body.String(), err)
	}
	return v
}

func (f *fixture) user(login string) store.User {
	f.t.Helper()
	u, err := f.db.UserByLogin(f.t.Context(), login)
	if err != nil {
		f.t.Fatalf("user %s: %v", login, err)
	}
	return u
}
