package server

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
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
	devices  map[clock.ReplicaID]memDevice
	// nextReplica is the last issued replica; like the identity column it
	// never goes back.
	nextReplica clock.ReplicaID
	// fail, if set, is returned by every method but Ping.
	fail error
	// failCommit and failLoad, if set, are returned by CommitPage and
	// LoadPage only.
	failCommit, failLoad error
	// loads counts the LoadPage calls.
	loads int
}

type memDevice struct {
	user          int64
	created, seen time.Time
}

type memSession struct {
	user             int64
	created, expires time.Time
}

type memPage struct {
	title      string
	epoch      uint64
	seq, floor uint64
	state      []byte
	log        []hub.Entry
}

func newMemDB() *memDB {
	return &memDB{
		users:    make(map[int64]store.User),
		sessions: make(map[string]memSession),
		pages:    make(map[int64]memPage),
		grants:   make(map[[2]int64]string),
		devices:  make(map[clock.ReplicaID]memDevice),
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
	for r, d := range m.devices {
		if d.user == id {
			delete(m.devices, r)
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
	m.pages[m.nextPage] = memPage{title: title, epoch: epoch, floor: 1, state: slices.Clone(state)}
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

func (m *memDB) CreateDevice(_ context.Context, userID int64, now time.Time) (clock.ReplicaID, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return 0, m.fail
	}
	if _, ok := m.users[userID]; !ok {
		return 0, store.ErrNotFound
	}
	n := 0
	for _, d := range m.devices {
		if d.user == userID {
			n++
		}
	}
	if n >= store.MaxDevices {
		return 0, store.ErrDeviceLimit
	}
	m.nextReplica++
	m.devices[m.nextReplica] = memDevice{userID, now, now}
	return m.nextReplica, nil
}

func (m *memDB) TouchDevice(_ context.Context, replica clock.ReplicaID, userID int64, now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	d, ok := m.devices[replica]
	if !ok || d.user != userID {
		return store.ErrNotFound
	}
	d.seen = now
	m.devices[replica] = d
	return nil
}

func (m *memDB) PageAccess(_ context.Context, pageID, userID int64, admin bool) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return "", m.fail
	}
	if _, ok := m.pages[pageID]; !ok {
		return "", store.ErrNotFound
	}
	if admin {
		return accessEdit, nil
	}
	a, ok := m.grants[[2]int64{pageID, userID}]
	if !ok {
		return "", store.ErrNotFound
	}
	return a, nil
}

func (m *memDB) LoadPage(_ context.Context, id int64) (hub.Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.loads++
	if m.fail != nil {
		return hub.Snapshot{}, m.fail
	}
	if m.failLoad != nil {
		return hub.Snapshot{}, m.failLoad
	}
	p, ok := m.pages[id]
	if !ok {
		return hub.Snapshot{}, store.ErrNotFound
	}
	snap := hub.Snapshot{Epoch: p.epoch, Seq: p.seq, Floor: p.floor, State: slices.Clone(p.state)}
	for _, e := range p.log {
		e.Delta = slices.Clone(e.Delta)
		snap.Log = append(snap.Log, e)
	}
	return snap, nil
}

// errStale is the error of a commit on another epoch or position.
var errStale = errors.New("memdb: the stored page is not where the commit starts")

func (m *memDB) CommitPage(_ context.Context, id int64, c *hub.Commit) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail != nil {
		return m.fail
	}
	if m.failCommit != nil {
		return m.failCommit
	}
	p, ok := m.pages[id]
	if !ok {
		return store.ErrNotFound
	}
	if p.epoch != c.Update.Epoch || p.seq+1 != c.Entry.Seq {
		return errStale
	}
	e := c.Entry
	e.Delta = bytes.Clone(e.Delta)
	p.log = append(slices.Clone(p.log), e)
	p.log = slices.DeleteFunc(p.log, func(e hub.Entry) bool { return e.Seq < c.Floor })
	p.state, p.seq, p.floor = bytes.Clone(c.State), e.Seq, c.Floor
	m.pages[id] = p
	return nil
}

// page returns the stored page id, for tests.
func (m *memDB) page(id int64) memPage {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pages[id]
}

// loadCount returns how often LoadPage ran, for tests.
func (m *memDB) loadCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.loads
}

// setFail makes CommitPage and LoadPage fail with commit and load; nil
// errors heal them.
func (m *memDB) setFail(commit, load error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failCommit, m.failLoad = commit, load
}
