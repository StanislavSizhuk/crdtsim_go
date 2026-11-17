package server

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/crypto/argon2"
)

// ErrInvalid is wrapped by the input rules of tech.md §22.7; the API maps it
// to 400 invalid and crdtserver admin to exit code 2.
var ErrInvalid = errors.New("invalid input")

// loginRule is the login rule of §22.7, applied after lowercasing.
var loginRule = regexp.MustCompile(`^[a-z0-9._-]{3,32}$`)

// Password and title bounds of §22.7.
const (
	minPasswordBytes = 10
	maxPasswordBytes = 128
	maxTitleRunes    = 100
)

// argon2id parameters of §22.7. They are part of every stored hash, so a
// later change keeps the old hashes verifiable.
const (
	argonMemoryKiB = 19456
	argonTime      = 2
	argonThreads   = 1
	argonSaltLen   = 16
	argonKeyLen    = 32
)

// dummyHash is checked for an unknown login, so the response time does not
// reveal which logins exist (§22.7). Its salt and key are zero bytes: no
// password produces that key, and verifying it costs a full argon2id run.
const dummyHash = "$argon2id$v=19$m=19456,t=2,p=1$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"

// NormalizeLogin lowercases login and checks the login rule of §22.7. Every
// login is stored and looked up in this form.
func NormalizeLogin(login string) (string, error) {
	l := strings.ToLower(login)
	if !loginRule.MatchString(l) {
		return "", fmt.Errorf("a login has 3 to 32 of a-z, 0-9, '.', '_', '-': %w", ErrInvalid)
	}
	return l, nil
}

// CheckPassword checks the password rule of §22.7: valid UTF-8 of 10 to 128
// bytes. Nothing is trimmed.
func CheckPassword(pw string) error {
	if !utf8.ValidString(pw) || len(pw) < minPasswordBytes || len(pw) > maxPasswordBytes {
		return fmt.Errorf("a password has %d to %d bytes of UTF-8: %w", minPasswordBytes, maxPasswordBytes, ErrInvalid)
	}
	return nil
}

// checkTitle checks the title rule of §22.7 and §22.8: valid UTF-8 of 1 to
// 100 code points.
func checkTitle(t string) error {
	if !utf8.ValidString(t) || t == "" || utf8.RuneCountInString(t) > maxTitleRunes {
		return fmt.Errorf("a title has 1 to %d characters: %w", maxTitleRunes, ErrInvalid)
	}
	return nil
}

// HashPassword checks pw and returns its argon2id hash as the PHC string of
// §22.7, with a fresh salt from crypto/rand.
func HashPassword(pw string) (string, error) {
	if err := CheckPassword(pw); err != nil {
		return "", err
	}
	salt := make([]byte, argonSaltLen)
	// crypto/rand.Read never returns an error: it crashes the program if
	// the system source fails.
	_, _ = rand.Read(salt)
	key := argon2.IDKey([]byte(pw), salt, argonTime, argonMemoryKiB, argonThreads, argonKeyLen)
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s", argon2.Version,
		argonMemoryKiB, argonTime, argonThreads,
		base64.RawStdEncoding.EncodeToString(salt), base64.RawStdEncoding.EncodeToString(key)), nil
}

// phc is a parsed argon2id PHC string.
type phc struct {
	memory  uint32
	time    uint32
	threads uint8
	salt    []byte
	key     []byte
}

// Bounds of the parameters parsePHC accepts. The hashes come from our own
// database, but a corrupt row must not make one login allocate gigabytes.
const (
	maxPHCMemoryKiB = 1 << 20
	maxPHCTime      = 16
)

// parsePHC parses $argon2id$v=19$m=<m>,t=<t>,p=<p>$<salt>$<key> with
// base64 without padding, as HashPassword writes it.
func parsePHC(s string) (phc, error) {
	bad := errors.New("server: malformed password hash")
	parts := strings.Split(s, "$")
	if len(parts) != 6 || parts[0] != "" || parts[1] != "argon2id" || parts[2] != "v="+strconv.Itoa(argon2.Version) {
		return phc{}, bad
	}
	params := strings.Split(parts[3], ",")
	if len(params) != 3 {
		return phc{}, bad
	}
	var vals [3]uint64
	for i, name := range []string{"m=", "t=", "p="} {
		v, ok := strings.CutPrefix(params[i], name)
		if !ok {
			return phc{}, bad
		}
		n, err := strconv.ParseUint(v, 10, 32)
		if err != nil {
			return phc{}, bad
		}
		vals[i] = n
	}
	m, t, p := vals[0], vals[1], vals[2]
	if p < 1 || p > 255 || t < 1 || t > maxPHCTime || m < 8*p || m > maxPHCMemoryKiB {
		return phc{}, bad
	}
	salt, err := base64.RawStdEncoding.Strict().DecodeString(parts[4])
	if err != nil || len(salt) < 8 {
		return phc{}, bad
	}
	key, err := base64.RawStdEncoding.Strict().DecodeString(parts[5])
	if err != nil || len(key) < 16 || len(key) > 64 {
		return phc{}, bad
	}
	return phc{memory: uint32(m), time: uint32(t), threads: uint8(p), salt: salt, key: key}, nil
}

// verifyPassword reports whether pw matches the PHC string hash. The keys
// are compared in constant time. A malformed hash verifies the dummy hash
// instead, so it costs the same time, and never matches.
func verifyPassword(hash, pw string) bool {
	h, err := parsePHC(hash)
	ok := err == nil
	if !ok {
		h, _ = parsePHC(dummyHash)
	}
	key := argon2.IDKey([]byte(pw), h.salt, h.time, h.memory, h.threads, uint32(len(h.key)))
	return subtle.ConstantTimeCompare(key, h.key) == 1 && ok
}
