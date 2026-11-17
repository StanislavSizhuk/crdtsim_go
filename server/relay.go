package server

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
	"github.com/StanislavSizhuk/crdtsim/server/store"
)

// actorInbox bounds the messages waiting for an actor; a full inbox makes
// the readers wait, which slows down the clients of a busy page only.
const actorInbox = 64

// relay is the hub side of the server, the relay of the star (tech.md D12,
// §22.2): the page actors and every open connection. mu guards the maps and
// the connection counts of the actors; it is never held while blocking.
type relay struct {
	s *Server
	// stopCtx ends the actors at shutdown; connCtx, the base of every
	// connection, is cancelled only when the shutdown runs out of time.
	stopCtx    context.Context
	stop       context.CancelFunc
	connCtx    context.Context
	cancelConn context.CancelFunc

	mu      sync.Mutex
	stopped bool
	actors  map[int64]*actor
	conns   map[*conn]struct{}
	// wg counts the actor goroutines and the registered connections.
	wg sync.WaitGroup
}

func newRelay(s *Server) *relay {
	r := &relay{s: s, actors: make(map[int64]*actor), conns: make(map[*conn]struct{})}
	r.stopCtx, r.stop = context.WithCancel(context.Background())
	r.connCtx, r.cancelConn = context.WithCancel(context.Background())
	return r
}

// register adds c and joins it to the actor of its page, starting one if
// needed. It returns false after shutdown.
func (r *relay) register(c *conn) bool {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return false
	}
	a := r.actors[c.page]
	if a == nil {
		a = newActor(r, c.page)
		r.actors[c.page] = a
		r.wg.Add(1)
		go func() {
			defer r.wg.Done()
			a.run()
		}()
	}
	a.conns++
	c.actor = a
	r.conns[c] = struct{}{}
	r.wg.Add(1)
	r.mu.Unlock()
	a.post(joinMsg{c})
	return true
}

// unregister removes c after it closed and tells its actor.
func (r *relay) unregister(c *conn) {
	r.mu.Lock()
	delete(r.conns, c)
	c.actor.conns--
	r.mu.Unlock()
	c.actor.post(leaveMsg{c})
	r.wg.Done()
}

// each calls f for every open connection; f must not block.
func (r *relay) each(f func(c *conn)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for c := range r.conns {
		f(c)
	}
}

// closeUser closes the connections of user with auth, except those of
// the session keep (nil keeps none): a password change, a disable or a
// delete (§22.7).
func (r *relay) closeUser(user int64, keep []byte) {
	r.each(func(c *conn) {
		if c.user == user && (keep == nil || !bytes.Equal(c.session, keep)) {
			c.fail(hub.Auth, "session ended")
		}
	})
}

// closeSession closes the connections of one session with auth (logout).
func (r *relay) closeSession(tokenHash []byte) {
	r.each(func(c *conn) {
		if bytes.Equal(c.session, tokenHash) {
			c.fail(hub.Auth, "logged out")
		}
	})
}

// reaccess closes the connections that match, whose access changed to
// access(c) (§22.7 v29): with forbidden if the new access does not include
// the old one, else with 1000, so the client reconnects with the new access.
func (r *relay) reaccess(match func(c *conn) bool, access func(c *conn) string) {
	r.each(func(c *conn) {
		if !match(c) {
			return
		}
		if accessRank(access(c)) < accessRank(c.access) {
			c.fail(hub.Forbidden, "access withdrawn")
		} else {
			c.close(closeRequest{status: websocket.StatusNormalClosure, reason: "access changed"})
		}
	})
}

// regrant applies a grant change of user on page; access is the new grant,
// "" after a removal. A grant of an admin changes nothing: an admin keeps
// edit (§22.7).
func (r *relay) regrant(page, user int64, access string) {
	r.reaccess(func(c *conn) bool { return c.user == user && c.page == page && !c.admin },
		func(*conn) string { return access })
}

// pageGone closes every connection of a deleted page with page_gone
// through its actor.
func (r *relay) pageGone(page int64) {
	r.mu.Lock()
	a := r.actors[page]
	r.mu.Unlock()
	if a != nil {
		a.post(goneMsg{})
	}
}

// shutdown stops accepting connections and the actors; every connection
// closes with 1001. It waits until they are gone or ctx ends, then cuts
// the rest.
func (r *relay) shutdown(ctx context.Context) {
	r.mu.Lock()
	r.stopped = true
	r.mu.Unlock()
	r.stop()
	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		r.cancelConn()
		<-done
	}
}

// Messages of an actor.
type (
	joinMsg  struct{ c *conn }
	leaveMsg struct{ c *conn }
	helloMsg struct {
		c *conn
		h hub.Hello // the replica is a checked device of the user
	}
	pushMsg struct {
		c *conn
		p hub.Push
	}
	goneMsg struct{}
)

// member is what an actor knows of one of its connections.
type member struct {
	replica clock.ReplicaID
	hello   bool // the Hello reply is queued: the connection gets updates
}

// actor owns the hub.Page of one page (tech.md §22.2): every Hello, Push
// and broadcast of the page runs in its goroutine, so the core Page stays
// single-threaded.
type actor struct {
	r     *relay
	id    int64
	inbox chan any
	// done is closed when the actor ends; exit, set before, is how its
	// connections close.
	done chan struct{}
	exit closeRequest
	// conns counts the registered connections, under relay.mu, so an idle
	// actor never ends while a connection is joining.
	conns int

	page    *hub.Page // owned by the actor goroutine
	members map[*conn]*member
}

func newActor(r *relay, id int64) *actor {
	return &actor{r: r, id: id, inbox: make(chan any, actorInbox), done: make(chan struct{}), members: make(map[*conn]*member)}
}

// post hands m to the actor; a message to an ended actor is dropped, since
// its connections close by its exit.
func (a *actor) post(m any) {
	select {
	case a.inbox <- m:
	case <-a.done:
	}
}

func (a *actor) limits() hub.Limits {
	c := a.r.s.cfg
	return hub.Limits{MaxPageBytes: c.MaxPageBytes, LogKeepBytes: c.LogKeepBytes, LogKeepMs: int64(c.LogKeepDays) * 86_400_000}
}

// load reads the page from the database. It returns the close of every
// connection when the page cannot be served.
func (a *actor) load() (*hub.Page, *closeRequest) {
	ctx, cancel := context.WithTimeout(a.r.connCtx, dbTimeout)
	defer cancel()
	snap, err := a.r.s.db.LoadPage(ctx, a.id)
	if errors.Is(err, store.ErrNotFound) {
		gone := errorClose(hub.PageGone, "page deleted")
		return nil, &gone
	}
	if err == nil {
		var p *hub.Page
		if p, err = hub.LoadPage(snap, a.limits()); err == nil {
			return p, nil
		}
	}
	a.r.s.log.Error("loading a page failed", "page", a.id, "err", err)
	failed := errorClose(hub.Internal, "page unavailable")
	return nil, &failed
}

// run serves the page until it is deleted, fails, stays without
// connections for the idle time, or the server stops.
func (a *actor) run() {
	p, failed := a.load()
	if failed != nil {
		a.end(*failed)
		return
	}
	a.page = p
	idle := time.NewTimer(a.r.s.timing.idle)
	defer idle.Stop()
	for {
		select {
		case <-a.r.stopCtx.Done():
			a.end(closeRequest{status: websocket.StatusGoingAway, reason: "server stopping"})
			return
		case <-idle.C:
			if a.endIfIdle() {
				return
			}
		case m := <-a.inbox:
			switch m := m.(type) {
			case joinMsg:
				a.members[m.c] = &member{}
				idle.Stop()
			case leaveMsg:
				delete(a.members, m.c)
				if len(a.members) == 0 {
					idle.Reset(a.r.s.timing.idle)
				}
			case helloMsg:
				a.hello(m.c, m.h)
			case pushMsg:
				if failed := a.push(m.c, m.p); failed != nil {
					a.end(*failed)
					return
				}
			case goneMsg:
				a.end(errorClose(hub.PageGone, "page deleted"))
				return
			}
		}
	}
}

// end removes the actor from the relay and closes its connections with
// how, also those still joining: their writers watch done.
func (a *actor) end(how closeRequest) {
	a.r.mu.Lock()
	if a.r.actors[a.id] == a {
		delete(a.r.actors, a.id)
	}
	a.r.mu.Unlock()
	a.exit = how
	close(a.done)
}

// endIfIdle ends the actor if no connection is registered or joining.
func (a *actor) endIfIdle() bool {
	a.r.mu.Lock()
	idle := a.conns == 0
	if idle {
		delete(a.r.actors, a.id)
	}
	a.r.mu.Unlock()
	if idle {
		close(a.done)
	}
	return idle
}

// hello answers the Hello of c with one Update and adds c to the
// broadcast set (§22.9).
func (a *actor) hello(c *conn, h hub.Hello) {
	m := a.members[c]
	if m == nil {
		return // c left before its Hello arrived
	}
	u := a.page.Hello(h.Replica, h)
	m.replica, m.hello = h.Replica, true
	c.send(u.Encode())
}

// push handles a Push of c (§22.9): the commit is stored before anything is
// sent. It returns how the page ends when it can no longer be served.
func (a *actor) push(c *conn, p hub.Push) *closeRequest {
	m := a.members[c]
	if m == nil || !m.hello {
		return nil // c left; its push is not acknowledged
	}
	s := a.r.s
	ack, commit, err := a.page.Push(s.now().UnixMilli(), m.replica, p)
	switch {
	case errors.Is(err, hub.ErrTooLarge):
		c.fail(hub.TooLarge, "page too large")
		return nil
	case err != nil:
		s.log.Warn("push refused", "user", c.user, "page", a.id, "replica", m.replica, "err", err)
		c.fail(hub.Corrupt, "push refused")
		return nil
	case commit == nil:
		c.send(ack.Encode())
		return nil
	}
	ctx, cancel := context.WithTimeout(a.r.connCtx, dbTimeout)
	err = s.db.CommitPage(ctx, a.id, commit)
	cancel()
	if err != nil {
		// The page in memory is ahead of the database: nobody may see the
		// push, so the sender gets internal and the page is read again.
		s.log.Error("commit failed", "page", a.id, "seq", commit.Entry.Seq, "err", err)
		c.fail(hub.Internal, "commit failed")
		if errors.Is(err, store.ErrNotFound) {
			gone := errorClose(hub.PageGone, "page deleted")
			return &gone
		}
		page, failed := a.load()
		if failed != nil {
			return failed
		}
		a.page = page
		return nil
	}
	c.send(ack.Encode())
	update := commit.Update.Encode()
	for other, om := range a.members {
		if other != c && om.hello {
			other.send(update)
		}
	}
	return nil
}
