package server

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/StanislavSizhuk/crdtsim/server/store"
)

// memDB is an in-memory DB with the semantics of the store API of tech.md
// §22.6, so the HTTP tests (T27) run without PostgreSQL. T28 checks the real
// store against the same contract.
type memDB struct {
	mu       sync.Mutex
	nextUser int64
	nextPage int64
	users    map[int64]store.User
	sessions map[string]memSession // key: string(token hash)
	pages    map[int64]memPage
	grants   map[[2]int64]string // (page, user) → access
	// fail, if set, is returned by every method but Ping.
	fail error
}

type memSession struct {
	user             int64
	created, expires time.Time
}

type memPage struct {
	title string
	epoch uint64
	state []byte
}

func newMemDB() *memDB {
	return &memDB{
		users:    make(map[int64]store.User),
		sessions: make(map[string]memSession),
		pages:    make(map[int64]memPage),
		grants:   make(map[[2]int64]string),
	}
}

func (m *memDB) Ping(context.Context) error { return nil }

func (m *memDB) CreateUser(_ context.Context, login, hash string, admin bool) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return 0, m.fail
	}
	for _, u := range m.users {
		if u.Login == login {
			return 0, store.ErrLoginTaken
		}
	}
	m.nextUser++
	m.users[m.nextUser] = store.User{ID: m.nextUser, Login: login, PasswordHash: hash, Admin: admin,
		CreatedAt: time.Date(2026, 11, 16, 21, 17, 41, 123456789, time.FixedZone("EET", 2*3600))}
	return m.nextUser, nil
}

func (m *memDB) UserByLogin(_ context.Context, login string) (store.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return store.User{}, m.fail
	}
	for _, u := range m.users {
		if u.Login == login {
			return u, nil
		}
	}
	return store.User{}, store.ErrNotFound
}

func (m *memDB) Users(context.Context) ([]store.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return nil, m.fail
	}
	var us []store.User
	for _, u := range m.users {
		us = append(us, u)
	}
	slices.SortFunc(us, func(a, b store.User) int { return cmp.Compare(a.Login, b.Login) })
	return us, nil
}

// enabledAdminsBut counts the enabled admins other than id. The caller
// holds mu.
func (m *memDB) enabledAdminsBut(id int64) int {
	n := 0
	for _, u := range m.users {
		if u.ID != id && u.Admin && !u.Disabled {
			n++
		}
	}
	return n
}

func (m *memDB) dropSessions(user int64, keep []byte) {
	for k, s := range m.sessions {
		if s.user == user && (keep == nil || k != string(keep)) {
			delete(m.sessions, k)
		}
	}
}

func (m *memDB) UpdateUser(_ context.Context, id int64, p store.UserPatch, keep []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	u, ok := m.users[id]
	if !ok {
		return store.ErrNotFound
	}
	next := u
	if p.PasswordHash != nil {
		next.PasswordHash = *p.PasswordHash
	}
	if p.Admin != nil {
		next.Admin = *p.Admin
	}
	if p.Disabled != nil {
		next.Disabled = *p.Disabled
	}
	if u.Admin && !u.Disabled && !(next.Admin && !next.Disabled) && m.enabledAdminsBut(id) == 0 {
		return store.ErrLastAdmin
	}
	m.users[id] = next
	if p.PasswordHash != nil || (p.Disabled != nil && *p.Disabled) {
		m.dropSessions(id, keep)
	}
	return nil
}

func (m *memDB) DeleteUser(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	u, ok := m.users[id]
	if !ok {
		return store.ErrNotFound
	}
	if u.Admin && !u.Disabled && m.enabledAdminsBut(id) == 0 {
		return store.ErrLastAdmin
	}
	delete(m.users, id)
	m.dropSessions(id, nil)
	for k := range m.grants {
		if k[1] == id {
			delete(m.grants, k)
		}
	}
	return nil
}

func (m *memDB) CreateSession(_ context.Context, tokenHash []byte, userID int64, created, expires time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	if _, ok := m.users[userID]; !ok {
		return store.ErrNotFound
	}
	m.sessions[string(tokenHash)] = memSession{userID, created, expires}
	return nil
}

func (m *memDB) SessionUser(_ context.Context, tokenHash []byte, now time.Time) (store.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return store.User{}, m.fail
	}
	s, ok := m.sessions[string(tokenHash)]
	if !ok || !s.expires.After(now) {
		return store.User{}, store.ErrNotFound
	}
	u := m.users[s.user]
	if u.Disabled {
		return store.User{}, store.ErrNotFound
	}
	return u, nil
}

func (m *memDB) DeleteSession(_ context.Context, tokenHash []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	delete(m.sessions, string(tokenHash))
	return nil
}

func (m *memDB) DeleteExpiredSessions(_ context.Context, now time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return 0, m.fail
	}
	var n int64
	for k, s := range m.sessions {
		if !s.expires.After(now) {
			delete(m.sessions, k)
			n++
		}
	}
	return n, nil
}

func (m *memDB) CreatePage(_ context.Context, title string, epoch uint64, state []byte) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return 0, m.fail
	}
	m.nextPage++
	m.pages[m.nextPage] = memPage{title, epoch, slices.Clone(state)}
	return m.nextPage, nil
}

func (m *memDB) RenamePage(_ context.Context, id int64, title string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	p, ok := m.pages[id]
	if !ok {
		return store.ErrNotFound
	}
	p.title = title
	m.pages[id] = p
	return nil
}

func (m *memDB) DeletePage(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	if _, ok := m.pages[id]; !ok {
		return store.ErrNotFound
	}
	delete(m.pages, id)
	for k := range m.grants {
		if k[0] == id {
			delete(m.grants, k)
		}
	}
	return nil
}

func (m *memDB) Pages(_ context.Context, userID int64, admin bool) ([]store.PageInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return nil, m.fail
	}
	var ps []store.PageInfo
	for id, p := range m.pages {
		access := accessEdit
		if !admin {
			var ok bool
			if access, ok = m.grants[[2]int64{id, userID}]; !ok {
				continue
			}
		}
		ps = append(ps, store.PageInfo{ID: id, Title: p.title, Access: access})
	}
	slices.SortFunc(ps, func(a, b store.PageInfo) int { return cmp.Compare(a.ID, b.ID) })
	return ps, nil
}

func (m *memDB) Grants(_ context.Context, pageID int64) ([]store.Grant, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return nil, m.fail
	}
	if _, ok := m.pages[pageID]; !ok {
		return nil, store.ErrNotFound
	}
	var gs []store.Grant
	for k, a := range m.grants {
		if k[0] == pageID {
			gs = append(gs, store.Grant{UserID: k[1], Login: m.users[k[1]].Login, Access: a})
		}
	}
	slices.SortFunc(gs, func(a, b store.Grant) int { return cmp.Compare(a.Login, b.Login) })
	return gs, nil
}

func (m *memDB) SetGrant(_ context.Context, pageID, userID int64, access string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	if _, ok := m.pages[pageID]; !ok {
		return store.ErrNotFound
	}
	if _, ok := m.users[userID]; !ok {
		return store.ErrNotFound
	}
	m.grants[[2]int64{pageID, userID}] = access
	return nil
}

func (m *memDB) DeleteGrant(_ context.Context, pageID, userID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	_, page := m.pages[pageID]
	_, user := m.users[userID]
	if !page || !user {
		return store.ErrNotFound
	}
	delete(m.grants, [2]int64{pageID, userID})
	return nil
}

// sessionCount is the number of sessions of user, for tests.
func (m *memDB) sessionCount(user int64) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, s := range m.sessions {
		if s.user == user {
			n++
		}
	}
	return n
}
