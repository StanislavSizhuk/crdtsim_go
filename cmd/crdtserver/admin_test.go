package main

import (
	"bytes"
	"context"
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/server/store"
)

// fakeAdminStore keeps users in memory and counts the calls.
type fakeAdminStore struct {
	users   map[string]store.User
	updates []store.UserPatch
	keeps   [][]byte
	opened  int
	closed  int
	openErr error
}

func newFakeAdminStore() *fakeAdminStore {
	return &fakeAdminStore{users: map[string]store.User{"alice": {ID: 7, Login: "alice", PasswordHash: "old"}}}
}

func (f *fakeAdminStore) open(context.Context, store.Config) (adminStore, error) {
	f.opened++
	if f.openErr != nil {
		return nil, f.openErr
	}
	return f, nil
}

func (f *fakeAdminStore) CreateUser(_ context.Context, login, hash string, admin bool) (int64, error) {
	if _, ok := f.users[login]; ok {
		return 0, store.ErrLoginTaken
	}
	id := int64(100 + len(f.users))
	f.users[login] = store.User{ID: id, Login: login, PasswordHash: hash, Admin: admin}
	return id, nil
}

func (f *fakeAdminStore) UserByLogin(_ context.Context, login string) (store.User, error) {
	u, ok := f.users[login]
	if !ok {
		return store.User{}, store.ErrNotFound
	}
	return u, nil
}

func (f *fakeAdminStore) UpdateUser(_ context.Context, id int64, p store.UserPatch, keep []byte) error {
	f.updates = append(f.updates, p)
	f.keeps = append(f.keeps, keep)
	for login, u := range f.users {
		if u.ID == id {
			u.PasswordHash = *p.PasswordHash
			f.users[login] = u
			return nil
		}
	}
	return store.ErrNotFound
}

func (f *fakeAdminStore) Close() { f.closed++ }

// phcPrefix is the start of the PHC string of tech.md §22.7.
var phcPrefix = regexp.MustCompile(`^\$argon2id\$v=19\$m=19456,t=2,p=1\$`)

func runAdminWith(t *testing.T, st *fakeAdminStore, env map[string]string, stdin string, args ...string) (int, string, string) {
	t.Helper()
	if env == nil {
		env = map[string]string{"DB_PASSWORD_FILE": writeFile(t, "dbpw")}
	}
	var stdout, stderr bytes.Buffer
	code := runAdmin(context.Background(), args, mapEnv(env), strings.NewReader(stdin), &stdout, &stderr, st.open)
	return code, stdout.String(), stderr.String()
}

// TestAdminInvalidInput: every invalid input is exit 2, never opens the
// database and never prints the password (tech.md §22.5).
func TestAdminInvalidInput(t *testing.T) {
	const pw = "s3cret-password"
	tests := []struct {
		name  string
		stdin string
		args  []string
		env   map[string]string
	}{
		{"no command", pw, nil, nil},
		{"unknown command", pw, []string{"delete", "-login", "alice"}, nil},
		{"no login", pw, []string{"create"}, nil},
		{"short login", pw, []string{"create", "-login", "ab"}, nil},
		{"bad login", pw, []string{"create", "-login", "al ice"}, nil},
		{"extra argument", pw, []string{"create", "-login", "frank", "extra"}, nil},
		{"unknown flag", pw, []string{"create", "-login", "frank", "-root"}, nil},
		{"admin flag on password", pw, []string{"password", "-login", "alice", "-admin"}, nil},
		{"empty stdin", "", []string{"create", "-login", "frank"}, nil},
		{"empty first line", "\n" + pw + "\n", []string{"create", "-login", "frank"}, nil},
		{"short password", "s3cret\n", []string{"create", "-login", "frank"}, nil},
		{"long password", strings.Repeat("p", 129) + "\n", []string{"password", "-login", "alice"}, nil},
		{"invalid UTF-8", pw + "\xff\n", []string{"create", "-login", "frank"}, nil},
		{"bad db config", pw, []string{"create", "-login", "frank"}, map[string]string{"DB_PASSWORD_FILE": "/nonexistent"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := newFakeAdminStore()
			code, out, errOut := runAdminWith(t, st, tt.env, tt.stdin, tt.args...)
			if code != exitConfig {
				t.Fatalf("exit %d, want %d; stderr %q", code, exitConfig, errOut)
			}
			if st.opened != 0 {
				t.Error("the database was opened for invalid input")
			}
			if strings.Contains(out+errOut, "s3cret") {
				t.Errorf("output reveals the password: %q %q", out, errOut)
			}
		})
	}
}

func TestAdminCreate(t *testing.T) {
	for _, tt := range []struct {
		name  string
		args  []string
		stdin string
		admin bool
	}{
		{"admin", []string{"create", "-login", "Root", "-admin"}, "root password one\n", true},
		{"user", []string{"create", "-login", "frank"}, "frank password\r\n", false},
		{"no newline", []string{"create", "-login", "frank"}, "frank password", false},
		{"only the first line", []string{"create", "-login", "frank"}, "frank password\nsecond line\n", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			st := newFakeAdminStore()
			code, out, errOut := runAdminWith(t, st, nil, tt.stdin, tt.args...)
			if code != exitOK {
				t.Fatalf("exit %d; stderr %q", code, errOut)
			}
			login := strings.ToLower(tt.args[2])
			u, ok := st.users[login]
			if !ok || u.Admin != tt.admin || !phcPrefix.MatchString(u.PasswordHash) {
				t.Fatalf("stored %+v, want %s with admin %t and an argon2id hash", u, login, tt.admin)
			}
			if !strings.Contains(out, login) || st.closed != 1 {
				t.Errorf("stdout %q, closed %d", out, st.closed)
			}
			if strings.Contains(out+errOut, "password") && strings.Contains(out+errOut, strings.TrimSpace(tt.stdin)) {
				t.Errorf("output reveals the password: %q %q", out, errOut)
			}
		})
	}
}

func TestAdminCreateExisting(t *testing.T) {
	st := newFakeAdminStore()
	code, _, errOut := runAdminWith(t, st, nil, "alice password\n", "create", "-login", "ALICE")
	if code != exitRuntime || !strings.Contains(errOut, "exists") {
		t.Fatalf("exit %d, stderr %q; want 1 and a message", code, errOut)
	}
	if st.users["alice"].PasswordHash != "old" {
		t.Error("an existing user was changed")
	}
}

func TestAdminPassword(t *testing.T) {
	st := newFakeAdminStore()
	code, out, errOut := runAdminWith(t, st, nil, "alice new password\n", "password", "-login", "alice")
	if code != exitOK {
		t.Fatalf("exit %d; stderr %q", code, errOut)
	}
	if len(st.updates) != 1 || st.updates[0].PasswordHash == nil || st.updates[0].Admin != nil || st.updates[0].Disabled != nil {
		t.Fatalf("updates %+v, want one password change", st.updates)
	}
	// keep = nil: the command keeps no session of the user.
	if st.keeps[0] != nil {
		t.Error("admin password keeps a session")
	}
	if !phcPrefix.MatchString(st.users["alice"].PasswordHash) || !strings.Contains(out, "alice") {
		t.Errorf("hash %q, stdout %q", st.users["alice"].PasswordHash, out)
	}

	code, _, errOut = runAdminWith(t, newFakeAdminStore(), nil, "nobody password\n", "password", "-login", "nobody")
	if code != exitRuntime || !strings.Contains(errOut, "nobody") {
		t.Fatalf("unknown login: exit %d, stderr %q; want 1", code, errOut)
	}
}

func TestAdminDatabaseUnreachable(t *testing.T) {
	st := newFakeAdminStore()
	st.openErr = errors.New("connection refused")
	for _, args := range [][]string{{"create", "-login", "frank"}, {"password", "-login", "alice"}} {
		code, _, errOut := runAdminWith(t, st, nil, "some password\n", args...)
		if code != exitRuntime || !strings.Contains(errOut, "connection refused") {
			t.Errorf("%v: exit %d, stderr %q; want 1", args, code, errOut)
		}
	}
}

// TestAdminRealStoreUnreachable runs admin through run and the real store:
// a refused connection is exit 1 and no password leaks.
func TestAdminRealStoreUnreachable(t *testing.T) {
	const dbSecret, userSecret = "pw-31c5", "user-pw-8e1f"
	env := map[string]string{"DB_HOST": "127.0.0.1", "DB_PASSWORD_FILE": writeFile(t, dbSecret)}
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"admin", "create", "-login", "frank"}, mapEnv(env),
		strings.NewReader(userSecret+"\n"), &stdout, &stderr)
	if code != exitRuntime {
		t.Fatalf("exit %d, want 1; stderr %q", code, stderr.String())
	}
	if out := stdout.String() + stderr.String(); strings.Contains(out, dbSecret) || strings.Contains(out, userSecret) {
		t.Fatalf("output reveals a password: %q", out)
	}
}

func TestReadPasswordLine(t *testing.T) {
	tests := []struct {
		in, want string
		ok       bool
	}{
		{"pw\n", "pw", true},
		{"pw\r\n", "pw", true},
		{"pw", "pw", true},
		{" pw \n", " pw ", true},
		{"pw\r\r\n", "pw\r", true},
		{"a\nb\n", "a", true},
		{"", "", false},
		{"\n", "", false},
		{"\r\n", "", false},
	}
	for _, tt := range tests {
		got, err := readPasswordLine(strings.NewReader(tt.in))
		if tt.ok != (err == nil) || got != tt.want {
			t.Errorf("readPasswordLine(%q) = %q, %v; want %q, ok %v", tt.in, got, err, tt.want, tt.ok)
		}
	}
}

func TestAdminHelp(t *testing.T) {
	for _, args := range [][]string{{"admin", "help"}, {"admin"}} {
		code, out, errOut := runCmd(t, nil, args...)
		want := exitOK
		if len(args) == 1 {
			want = exitConfig
		}
		if code != want || !strings.Contains(out+errOut, "admin <command>") {
			t.Errorf("%v: exit %d, output %q", args, code, out+errOut)
		}
	}
}
