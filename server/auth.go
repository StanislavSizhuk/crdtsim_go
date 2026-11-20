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

var ErrInvalid = errors.New("invalid input")

var loginRule = regexp.MustCompile(`^[a-z0-9._-]{3,32}$`)

const (
	minPasswordBytes = 10
	maxPasswordBytes = 128
	maxTitleRunes    = 100
)

const (
	argonMemoryKiB = 19456
	argonTime      = 2
	argonThreads   = 1
	argonSaltLen   = 16
	argonKeyLen    = 32
)

// dummyHash is verified for unknown logins so timing does not reveal which
// logins exist. Its key is all zeros: no password matches it.
const dummyHash = "$argon2id$v=19$m=19456,t=2,p=1$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"

func NormalizeLogin(login string) (string, error) {
	l := strings.ToLower(login)
	if !loginRule.MatchString(l) {
		return "", fmt.Errorf("a login has 3 to 32 of a-z, 0-9, '.', '_', '-': %w", ErrInvalid)
	}
	return l, nil
}

func CheckPassword(pw string) error {
	if !utf8.ValidString(pw) || len(pw) < minPasswordBytes || len(pw) > maxPasswordBytes {
		return fmt.Errorf("a password has %d to %d bytes of UTF-8: %w", minPasswordBytes, maxPasswordBytes, ErrInvalid)
	}
	return nil
}

func checkTitle(t string) error {
	if !utf8.ValidString(t) || t == "" || utf8.RuneCountInString(t) > maxTitleRunes {
		return fmt.Errorf("a title has 1 to %d characters: %w", maxTitleRunes, ErrInvalid)
	}
	return nil
}

func HashPassword(pw string) (string, error) {
	if err := CheckPassword(pw); err != nil {
		return "", err
	}
	salt := make([]byte, argonSaltLen)
	// crypto/rand.Read never returns an error: it crashes the program if the
	// system source fails
	_, _ = rand.Read(salt)
	key := argon2.IDKey([]byte(pw), salt, argonTime, argonMemoryKiB, argonThreads, argonKeyLen)
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s", argon2.Version,
		argonMemoryKiB, argonTime, argonThreads,
		base64.RawStdEncoding.EncodeToString(salt), base64.RawStdEncoding.EncodeToString(key)), nil
}

type phc struct {
	memory  uint32
	time    uint32
	threads uint8
	salt    []byte
	key     []byte
}

const (
	maxPHCMemoryKiB = 1 << 20
	maxPHCTime      = 16
)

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

func verifyPassword(hash, pw string) bool {
	h, err := parsePHC(hash)
	ok := err == nil
	if !ok {
		h, _ = parsePHC(dummyHash)
	}
	key := argon2.IDKey([]byte(pw), h.salt, h.time, h.memory, h.threads, uint32(len(h.key)))
	return subtle.ConstantTimeCompare(key, h.key) == 1 && ok
}
