package server

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"time"

	"github.com/StanislavSizhuk/crdtsim/server/store"
)

// Session cookie of tech.md §22.7.
const (
	sessionCookie   = "sid"
	sessionTokenLen = 32
)

// session is the authenticated caller of a request.
type session struct {
	user      store.User
	tokenHash []byte
}

// newToken returns a fresh session token and the SHA-256 the database
// stores; the token itself is never stored or logged.
func newToken() (token, hash []byte) {
	token = make([]byte, sessionTokenLen)
	// crypto/rand.Read never returns an error: it crashes the program if
	// the system source fails.
	_, _ = rand.Read(token)
	h := sha256.Sum256(token)
	return token, h[:]
}

// cookieTokenHash returns the SHA-256 of the token in the sid cookie, or
// false if the request carries no well-formed token.
func cookieTokenHash(r *http.Request) ([]byte, bool) {
	c, err := r.Cookie(sessionCookie)
	if err != nil {
		return nil, false
	}
	token, err := base64.RawURLEncoding.Strict().DecodeString(c.Value)
	if err != nil || len(token) != sessionTokenLen {
		return nil, false
	}
	h := sha256.Sum256(token)
	return h[:], true
}

// setSessionCookie sends the cookie of §22.7. maxAge 0 clears it (logout).
func setSessionCookie(w http.ResponseWriter, token []byte, maxAge time.Duration) {
	c := &http.Cookie{
		Name:     sessionCookie,
		Value:    base64.RawURLEncoding.EncodeToString(token),
		Path:     "/",
		HttpOnly: true,
		Secure:   true,
		SameSite: http.SameSiteStrictMode,
		MaxAge:   int(maxAge / time.Second),
	}
	if maxAge <= 0 {
		// A negative MaxAge makes net/http send Max-Age=0.
		c.Value, c.MaxAge = "", -1
	}
	http.SetCookie(w, c)
}

// sessionLifetime is the absolute lifetime of a session (§22.4, §22.7).
func (s *Server) sessionLifetime() time.Duration {
	return time.Duration(s.cfg.SessionDays) * 24 * time.Hour
}

// authenticate returns the session of r. It writes 401 when there is none
// and 500 on a database error, and then returns false.
func (s *Server) authenticate(w http.ResponseWriter, r *http.Request) (*session, bool) {
	hash, ok := cookieTokenHash(r)
	if !ok {
		writeError(w, http.StatusUnauthorized, codeUnauthorized)
		return nil, false
	}
	u, err := s.db.SessionUser(r.Context(), hash, s.now())
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusUnauthorized, codeUnauthorized)
		return nil, false
	}
	if err != nil {
		s.internal(w, r, err)
		return nil, false
	}
	return &session{user: u, tokenHash: hash}, true
}
