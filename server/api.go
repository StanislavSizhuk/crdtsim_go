package server

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/StanislavSizhuk/crdtsim_go/repl/hub"
	"github.com/StanislavSizhuk/crdtsim_go/server/store"
)

const (
	codeInvalid      = "invalid"
	codeUnauthorized = "unauthorized"
	codeForbidden    = "forbidden"
	codeOrigin       = "origin"
	codeNotFound     = "not_found"
	codeLoginTaken   = "login_taken"
	codeLastAdmin    = "last_admin"
	codeDeviceLimit  = "device_limit"
	codeTooLarge     = "too_large"
	codeRateLimited  = "rate_limited"
	codeInternal     = "internal"
)

const maxBodyBytes = 16 << 10

const (
	accessRead = "read"
	accessEdit = "edit"
)

// routeAPI adds catch-all patterns so unknown /api/ paths and methods get
// 404 instead of the mux's 405.
func (s *Server) routeAPI() {
	m := s.mux
	m.HandleFunc("POST /api/login", s.login)
	m.HandleFunc("POST /api/logout", s.user(s.logout))
	m.HandleFunc("GET /api/me", s.user(s.me))
	m.HandleFunc("POST /api/me/password", s.user(s.changeOwnPassword))
	m.HandleFunc("POST /api/devices", s.user(s.createDevice))
	m.HandleFunc("GET /api/pages", s.user(s.listPages))
	m.HandleFunc("POST /api/pages", s.admin(s.createPage))
	m.HandleFunc("PATCH /api/pages/{id}", s.admin(s.renamePage))
	m.HandleFunc("DELETE /api/pages/{id}", s.admin(s.deletePage))
	m.HandleFunc("GET /api/pages/{id}/grants", s.admin(s.listGrants))
	m.HandleFunc("PUT /api/pages/{id}/grants/{user_id}", s.admin(s.setGrant))
	m.HandleFunc("DELETE /api/pages/{id}/grants/{user_id}", s.admin(s.deleteGrant))
	m.HandleFunc("GET /api/users", s.admin(s.listUsers))
	m.HandleFunc("POST /api/users", s.admin(s.createUser))
	m.HandleFunc("PATCH /api/users/{id}", s.admin(s.updateUser))
	m.HandleFunc("DELETE /api/users/{id}", s.admin(s.deleteUser))
	m.HandleFunc("/api/", notFound)
	m.HandleFunc("GET /ws/pages/{id}", s.wsPage)
	m.HandleFunc("/ws/", notFound)
}

func under(p, prefix string) bool {
	return p == prefix || strings.HasPrefix(p, prefix+"/")
}

// guard checks Origin and Content-Type before the session. Requiring
// application/json forces a CORS preflight on any cross-site request.
func (s *Server) guard(w http.ResponseWriter, r *http.Request) bool {
	p := path.Clean("/" + r.URL.Path)
	api, ws := under(p, "/api"), under(p, "/ws")
	if api {
		w.Header().Set("Cache-Control", "no-store")
	}
	unsafe := r.Method != http.MethodGet && r.Method != http.MethodHead
	if (api && unsafe) || ws {
		if o := r.Header.Get("Origin"); o == "" || o != s.cfg.PublicOrigin {
			writeError(w, http.StatusForbidden, codeOrigin)
			return false
		}
	}
	if api && unsafe {
		mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || mt != "application/json" {
			writeError(w, http.StatusBadRequest, codeInvalid)
			return false
		}
	}
	return true
}

type authedHandler func(w http.ResponseWriter, r *http.Request, sess *session)

func (s *Server) user(h authedHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if sess, ok := s.authenticate(w, r); ok {
			h(w, r, sess)
		}
	}
}

func (s *Server) admin(h authedHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sess, ok := s.authenticate(w, r)
		if !ok {
			return
		}
		if !sess.user.Admin {
			writeError(w, http.StatusForbidden, codeForbidden)
			return
		}
		h(w, r, sess)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, struct {
		Error string `json:"error"`
	}{code})
}

func notFound(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotFound, codeNotFound)
}

func (s *Server) internal(w http.ResponseWriter, r *http.Request, err error) {
	s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
	writeError(w, http.StatusInternalServerError, codeInternal)
}

func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		if mbe := (*http.MaxBytesError)(nil); errors.As(err, &mbe) {
			writeError(w, http.StatusRequestEntityTooLarge, codeTooLarge)
		} else {
			writeError(w, http.StatusBadRequest, codeInvalid)
		}
		return false
	}
	// A JSON null would decode into v without an error and leave it zero
	if t := bytes.TrimLeft(b, " \t\r\n"); len(t) == 0 || t[0] != '{' {
		writeError(w, http.StatusBadRequest, codeInvalid)
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, codeInvalid)
		return false
	}
	if _, err := dec.Token(); err != io.EOF {
		writeError(w, http.StatusBadRequest, codeInvalid)
		return false
	}
	return true
}

var idRule = regexp.MustCompile(`^[1-9][0-9]*$`)

func parseID(v string) (int64, bool) {
	if !idRule.MatchString(v) {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	return n, err == nil
}

func pathID(w http.ResponseWriter, r *http.Request, name string) (int64, bool) {
	n, ok := parseID(r.PathValue(name))
	if !ok {
		notFound(w, r)
	}
	return n, ok
}

func NewEpoch() uint64 {
	var b [8]byte
	for {
		_, _ = rand.Read(b[:])
		if e := binary.BigEndian.Uint64(b[:]) >> 1; e != 0 {
			return e
		}
	}
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Login    string `json:"login"`
		Password string `json:"password"`
	}
	if !decodeBody(w, r, &req) {
		return
	}
	now := s.now()
	keys := []string{"ip:" + clientIP(r)}
	login, lerr := NormalizeLogin(req.Login)
	if lerr == nil {
		keys = append(keys, "login:"+login)
	}
	if s.limiter.blocked(now, keys) {
		writeError(w, http.StatusTooManyRequests, codeRateLimited)
		return
	}
	var u store.User
	found := false
	if lerr == nil {
		var err error
		u, err = s.db.UserByLogin(r.Context(), login)
		switch {
		case err == nil:
			found = true
		case !errors.Is(err, store.ErrNotFound):
			s.internal(w, r, err)
			return
		}
	}
	hash := dummyHash
	if found {
		hash = u.PasswordHash
	}
	if !verifyPassword(hash, req.Password) || !found || u.Disabled {
		s.limiter.fail(now, keys)
		writeError(w, http.StatusUnauthorized, codeUnauthorized)
		return
	}
	token, th := newToken()
	err := s.db.CreateSession(r.Context(), th, u.ID, now, now.Add(s.sessionLifetime()))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusUnauthorized, codeUnauthorized)
		return
	}
	if err != nil {
		s.internal(w, r, err)
		return
	}
	setSessionCookie(w, token, s.sessionLifetime())
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request, sess *session) {
	s.accessMu.Lock()
	defer s.accessMu.Unlock()
	if err := s.db.DeleteSession(r.Context(), sess.tokenHash); err != nil {
		s.internal(w, r, err)
		return
	}
	s.relay.closeSession(sess.tokenHash)
	setSessionCookie(w, nil, 0)
	w.WriteHeader(http.StatusNoContent)
}

type meJSON struct {
	ID    int64  `json:"id"`
	Login string `json:"login"`
	Admin bool   `json:"admin"`
}

func (s *Server) me(w http.ResponseWriter, _ *http.Request, sess *session) {
	writeJSON(w, http.StatusOK, meJSON{sess.user.ID, sess.user.Login, sess.user.Admin})
}

func (s *Server) changeOwnPassword(w http.ResponseWriter, r *http.Request, sess *session) {
	var req struct {
		Old string `json:"old"`
		New string `json:"new"`
	}
	if !decodeBody(w, r, &req) {
		return
	}
	hash, err := HashPassword(req.New)
	if err != nil {
		writeError(w, http.StatusBadRequest, codeInvalid)
		return
	}
	if !verifyPassword(sess.user.PasswordHash, req.Old) {
		writeError(w, http.StatusForbidden, codeForbidden)
		return
	}
	s.accessMu.Lock()
	defer s.accessMu.Unlock()
	err = s.db.UpdateUser(r.Context(), sess.user.ID, store.UserPatch{PasswordHash: &hash}, sess.tokenHash)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusUnauthorized, codeUnauthorized)
		return
	}
	if err != nil {
		s.internal(w, r, err)
		return
	}
	s.relay.closeUser(sess.user.ID, sess.tokenHash)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) createDevice(w http.ResponseWriter, r *http.Request, sess *session) {
	replica, err := s.db.CreateDevice(r.Context(), sess.user.ID, s.now())
	switch {
	case errors.Is(err, store.ErrDeviceLimit):
		writeError(w, http.StatusConflict, codeDeviceLimit)
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusUnauthorized, codeUnauthorized)
	case err != nil:
		s.internal(w, r, err)
	default:
		s.log.Info("device created", "user", sess.user.ID, "replica", replica)
		writeJSON(w, http.StatusCreated, struct {
			Replica uint32 `json:"replica"`
		}{uint32(replica)})
	}
}

type pageJSON struct {
	ID     int64  `json:"id"`
	Title  string `json:"title"`
	Access string `json:"access"`
}

func (s *Server) listPages(w http.ResponseWriter, r *http.Request, sess *session) {
	ps, err := s.db.Pages(r.Context(), sess.user.ID, sess.user.Admin)
	if err != nil {
		s.internal(w, r, err)
		return
	}
	out := make([]pageJSON, 0, len(ps))
	for _, p := range ps {
		out = append(out, pageJSON{p.ID, p.Title, p.Access})
	}
	writeJSON(w, http.StatusOK, out)
}

type titleRequest struct {
	Title string `json:"title"`
}

func (s *Server) createPage(w http.ResponseWriter, r *http.Request, sess *session) {
	var req titleRequest
	if !decodeBody(w, r, &req) {
		return
	}
	if checkTitle(req.Title) != nil {
		writeError(w, http.StatusBadRequest, codeInvalid)
		return
	}
	epoch := NewEpoch()
	state := hub.NewPage(epoch, hub.Limits{}).Snapshot().State
	id, err := s.db.CreatePage(r.Context(), req.Title, epoch, state)
	if err != nil {
		s.internal(w, r, err)
		return
	}
	s.log.Info("page created", "page", id, "by", sess.user.ID)
	writeJSON(w, http.StatusCreated, struct {
		ID    int64  `json:"id"`
		Title string `json:"title"`
	}{id, req.Title})
}

func (s *Server) writeStoreError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		notFound(w, r)
	case errors.Is(err, store.ErrLoginTaken):
		writeError(w, http.StatusConflict, codeLoginTaken)
	case errors.Is(err, store.ErrLastAdmin):
		writeError(w, http.StatusConflict, codeLastAdmin)
	default:
		s.internal(w, r, err)
	}
}

func (s *Server) renamePage(w http.ResponseWriter, r *http.Request, sess *session) {
	var req titleRequest
	if !decodeBody(w, r, &req) {
		return
	}
	if checkTitle(req.Title) != nil {
		writeError(w, http.StatusBadRequest, codeInvalid)
		return
	}
	id, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	if err := s.db.RenamePage(r.Context(), id, req.Title); err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	s.log.Info("page renamed", "page", id, "by", sess.user.ID)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) deletePage(w http.ResponseWriter, r *http.Request, sess *session) {
	id, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	s.accessMu.Lock()
	defer s.accessMu.Unlock()
	if err := s.db.DeletePage(r.Context(), id); err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	s.relay.pageGone(id)
	s.log.Info("page deleted", "page", id, "by", sess.user.ID)
	w.WriteHeader(http.StatusNoContent)
}

type grantJSON struct {
	UserID int64  `json:"user_id"`
	Login  string `json:"login"`
	Access string `json:"access"`
}

func (s *Server) listGrants(w http.ResponseWriter, r *http.Request, _ *session) {
	id, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	gs, err := s.db.Grants(r.Context(), id)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	out := make([]grantJSON, 0, len(gs))
	for _, g := range gs {
		out = append(out, grantJSON{g.UserID, g.Login, g.Access})
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) setGrant(w http.ResponseWriter, r *http.Request, sess *session) {
	var req struct {
		Access string `json:"access"`
	}
	if !decodeBody(w, r, &req) {
		return
	}
	if req.Access != accessRead && req.Access != accessEdit {
		writeError(w, http.StatusBadRequest, codeInvalid)
		return
	}
	page, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	user, ok := pathID(w, r, "user_id")
	if !ok {
		return
	}
	s.accessMu.Lock()
	defer s.accessMu.Unlock()
	if err := s.db.SetGrant(r.Context(), page, user, req.Access); err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	s.relay.regrant(page, user, req.Access)
	s.log.Info("grant set", "page", page, "user", user, "access", req.Access, "by", sess.user.ID)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) deleteGrant(w http.ResponseWriter, r *http.Request, sess *session) {
	page, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	user, ok := pathID(w, r, "user_id")
	if !ok {
		return
	}
	s.accessMu.Lock()
	defer s.accessMu.Unlock()
	if err := s.db.DeleteGrant(r.Context(), page, user); err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	s.relay.regrant(page, user, "")
	s.log.Info("grant removed", "page", page, "user", user, "by", sess.user.ID)
	w.WriteHeader(http.StatusNoContent)
}

type userJSON struct {
	ID        int64  `json:"id"`
	Login     string `json:"login"`
	Admin     bool   `json:"admin"`
	Disabled  bool   `json:"disabled"`
	CreatedAt string `json:"created_at"`
}

func (s *Server) listUsers(w http.ResponseWriter, r *http.Request, _ *session) {
	us, err := s.db.Users(r.Context())
	if err != nil {
		s.internal(w, r, err)
		return
	}
	out := make([]userJSON, 0, len(us))
	for _, u := range us {
		out = append(out, userJSON{u.ID, u.Login, u.Admin, u.Disabled, u.CreatedAt.UTC().Format(time.RFC3339)})
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) createUser(w http.ResponseWriter, r *http.Request, sess *session) {
	var req struct {
		Login    string `json:"login"`
		Password string `json:"password"`
		Admin    bool   `json:"admin"`
	}
	if !decodeBody(w, r, &req) {
		return
	}
	login, err := NormalizeLogin(req.Login)
	if err != nil {
		writeError(w, http.StatusBadRequest, codeInvalid)
		return
	}
	hash, err := HashPassword(req.Password)
	if err != nil {
		writeError(w, http.StatusBadRequest, codeInvalid)
		return
	}
	id, err := s.db.CreateUser(r.Context(), login, hash, req.Admin)
	if err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	s.log.Info("user created", "user", id, "login", login, "admin", req.Admin, "by", sess.user.ID)
	writeJSON(w, http.StatusCreated, struct {
		ID int64 `json:"id"`
	}{id})
}

func (s *Server) updateUser(w http.ResponseWriter, r *http.Request, sess *session) {
	var req struct {
		Password *string `json:"password"`
		Admin    *bool   `json:"admin"`
		Disabled *bool   `json:"disabled"`
	}
	if !decodeBody(w, r, &req) {
		return
	}
	if req.Password == nil && req.Admin == nil && req.Disabled == nil {
		writeError(w, http.StatusBadRequest, codeInvalid)
		return
	}
	p := store.UserPatch{Admin: req.Admin, Disabled: req.Disabled}
	if req.Password != nil {
		hash, err := HashPassword(*req.Password)
		if err != nil {
			writeError(w, http.StatusBadRequest, codeInvalid)
			return
		}
		p.PasswordHash = &hash
	}
	id, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	var keep []byte
	if id == sess.user.ID && p.PasswordHash != nil && (p.Disabled == nil || !*p.Disabled) {
		keep = sess.tokenHash
	}
	s.accessMu.Lock()
	defer s.accessMu.Unlock()
	if err := s.db.UpdateUser(r.Context(), id, p, keep); err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	if p.PasswordHash != nil || (p.Disabled != nil && *p.Disabled) {
		s.relay.closeUser(id, keep)
	}
	if p.Admin != nil {
		s.reaccessAdmin(r, id, *p.Admin)
	}
	attrs := []any{"user", id, "password", p.PasswordHash != nil, "by", sess.user.ID}
	if req.Admin != nil {
		attrs = append(attrs, "admin", *req.Admin)
	}
	if req.Disabled != nil {
		attrs = append(attrs, "disabled", *req.Disabled)
	}
	s.log.Info("user changed", attrs...)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) deleteUser(w http.ResponseWriter, r *http.Request, sess *session) {
	id, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	s.accessMu.Lock()
	defer s.accessMu.Unlock()
	if err := s.db.DeleteUser(r.Context(), id); err != nil {
		s.writeStoreError(w, r, err)
		return
	}
	s.relay.closeUser(id, nil)
	s.log.Info("user deleted", "user", id, "by", sess.user.ID)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) reaccessAdmin(r *http.Request, id int64, admin bool) {
	changed := func(c *conn) bool { return c.user == id && c.admin != admin }
	if admin {
		s.relay.reaccess(changed, func(*conn) string { return accessEdit })
		return
	}
	ps, err := s.db.Pages(r.Context(), id, false)
	if err != nil {
		// the new access is unknown: 1000 makes the clients reconnect, and the
		// upgrade reads the access again
		s.log.Error("reading the grants of a demoted user failed", "user", id, "err", err)
		s.relay.reaccess(changed, func(c *conn) string { return c.access })
		return
	}
	grants := make(map[int64]string, len(ps))
	for _, p := range ps {
		grants[p.ID] = p.Access
	}
	s.relay.reaccess(changed, func(c *conn) string { return grants[c.page] })
}
