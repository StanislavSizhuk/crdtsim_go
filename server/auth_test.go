package server

import (
	"errors"
	"io"
	"log/slog"
	"regexp"
	"strings"
	"testing"
)

func jsonLog(w io.Writer) *slog.Logger { return slog.New(slog.NewJSONHandler(w, nil)) }

func TestNormalizeLogin(t *testing.T) {
	tests := []struct {
		in, want string
		ok       bool
	}{
		{"alice", "alice", true},
		{"Alice", "alice", true},
		{"a.b_c-9", "a.b_c-9", true},
		{"abc", "abc", true},
		{strings.Repeat("z", 32), strings.Repeat("z", 32), true},
		{"ab", "", false},
		{strings.Repeat("z", 33), "", false},
		{"", "", false},
		{"al ice", "", false},
		{"alice\n", "", false},
		{"al@ice", "", false},
		{"аліса", "", false},
	}
	for _, tt := range tests {
		got, err := NormalizeLogin(tt.in)
		if tt.ok != (err == nil) || got != tt.want {
			t.Errorf("NormalizeLogin(%q) = %q, %v; want %q, ok %v", tt.in, got, err, tt.want, tt.ok)
		}
		if err != nil && !errors.Is(err, ErrInvalid) {
			t.Errorf("NormalizeLogin(%q): %v does not wrap ErrInvalid", tt.in, err)
		}
	}
}

func TestCheckPassword(t *testing.T) {
	tests := []struct {
		pw string
		ok bool
	}{
		{"0123456789", true},
		{"012345678", false},
		{strings.Repeat("x", 128), true},
		{strings.Repeat("x", 129), false},
		{"ґґґґґ", true},           // 10 bytes in 5 letters
		{"ґґґґ", false},           // 8 bytes
		{"0123456789\xff", false}, // invalid UTF-8
		{" 12345678 ", true},      // nothing is trimmed
		{"", false},
	}
	for _, tt := range tests {
		err := CheckPassword(tt.pw)
		if tt.ok != (err == nil) {
			t.Errorf("CheckPassword(%q) = %v, want ok %v", tt.pw, err, tt.ok)
		}
		if err != nil && !errors.Is(err, ErrInvalid) {
			t.Errorf("CheckPassword(%q): %v does not wrap ErrInvalid", tt.pw, err)
		}
	}
}

func TestCheckTitle(t *testing.T) {
	for title, ok := range map[string]bool{
		"A":                       true,
		strings.Repeat("я", 100):  true,
		strings.Repeat("я", 101):  false,
		strings.Repeat("a", 100):  true,
		"":                        false,
		"bad \xff":                false,
		" spaces are characters ": true,
	} {
		if err := checkTitle(title); ok != (err == nil) {
			t.Errorf("checkTitle(%q) = %v, want ok %v", title, err, ok)
		}
	}
}

// phcRule is the PHC string of tech.md §22.7: 16-byte salt and 32-byte key
// in base64 without padding.
var phcRule = regexp.MustCompile(`^\$argon2id\$v=19\$m=19456,t=2,p=1\$[A-Za-z0-9+/]{22}\$[A-Za-z0-9+/]{43}$`)

func TestHashPassword(t *testing.T) {
	h1, err := HashPassword(testPassword)
	if err != nil {
		t.Fatal(err)
	}
	if !phcRule.MatchString(h1) {
		t.Fatalf("hash %q is not the PHC string of §22.7", h1)
	}
	h2, _ := HashPassword(testPassword)
	if h1 == h2 {
		t.Error("two hashes of one password share the salt")
	}
	if !verifyPassword(h1, testPassword) || !verifyPassword(h2, testPassword) {
		t.Error("a hash does not verify its password")
	}
	for _, wrong := range []string{"", "correct horse batter", "correct horse battery ", "Correct horse battery"} {
		if verifyPassword(h1, wrong) {
			t.Errorf("hash verifies %q", wrong)
		}
	}
	if _, err := HashPassword("short"); !errors.Is(err, ErrInvalid) {
		t.Errorf("HashPassword(short) = %v, want ErrInvalid", err)
	}
}

func TestDummyHash(t *testing.T) {
	h, err := parsePHC(dummyHash)
	if err != nil {
		t.Fatal(err)
	}
	if h.memory != argonMemoryKiB || h.time != argonTime || h.threads != argonThreads || len(h.salt) != argonSaltLen || len(h.key) != argonKeyLen {
		t.Errorf("dummy hash parameters %+v differ from the real ones, so its time differs", h)
	}
	if !phcRule.MatchString(dummyHash) {
		t.Error("dummy hash is not shaped like a real one")
	}
	for _, pw := range []string{"", testPassword} {
		if verifyPassword(dummyHash, pw) {
			t.Errorf("dummy hash verifies %q", pw)
		}
	}
}

func TestParsePHCRejects(t *testing.T) {
	good, err := HashPassword(testPassword)
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(good, "$")
	join := func(i int, v string) string {
		p := append([]string(nil), parts...)
		p[i] = v
		return strings.Join(p, "$")
	}
	for name, h := range map[string]string{
		"empty":         "",
		"argon2i":       join(1, "argon2i"),
		"version 16":    join(2, "v=16"),
		"no params":     join(3, ""),
		"params order":  join(3, "t=2,m=19456,p=1"),
		"huge memory":   join(3, "m=4294967295,t=2,p=1"),
		"zero time":     join(3, "m=19456,t=0,p=1"),
		"zero threads":  join(3, "m=19456,t=2,p=0"),
		"padded salt":   join(4, parts[4]+"=="),
		"bad salt":      join(4, "!!!!"),
		"short key":     join(5, "AAAA"),
		"extra part":    good + "$x",
		"missing part":  strings.Join(parts[:5], "$"),
		"leading space": " " + good,
	} {
		if _, err := parsePHC(h); err == nil {
			t.Errorf("%s: parsePHC(%q) accepted", name, h)
		}
		if verifyPassword(h, testPassword) {
			t.Errorf("%s: a malformed hash verifies", name)
		}
	}
}
