package server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
	"github.com/StanislavSizhuk/crdtsim/server/store"
)

// Limits and timing of the hub connections (tech.md §22.2, §22.9).
const (
	// maxClientMessage is the largest message a client may send.
	maxClientMessage = 1<<20 + 64
	// sendQueueLen bounds the writer queue; a full queue closes the
	// connection, and the client catches up on reconnect.
	sendQueueLen = 256
	// errorWriteTimeout bounds the write of an Error message before a close.
	errorWriteTimeout = 5 * time.Second
	// dbTimeout bounds every database call of a connection or an actor.
	dbTimeout = 10 * time.Second
)

// timing holds the intervals of §22.2 and §22.9; tests shorten them.
type timing struct {
	ping time.Duration // a ping and a session check every ping
	pong time.Duration // the pong of a ping must arrive within pong
	idle time.Duration // an actor without connections unloads after idle
}

var defaultTiming = timing{ping: 30 * time.Second, pong: 60 * time.Second, idle: 10 * time.Minute}

// Access ranks: an access includes every access of a lower rank (§22.7).
func accessRank(a string) int {
	switch a {
	case accessEdit:
		return 2
	case accessRead:
		return 1
	}
	return 0
}

// closeRequest is how a connection ends: an optional Error message, then a
// close frame with status and reason.
type closeRequest struct {
	code   hub.ErrCode // 0: no Error message
	text   string
	status websocket.StatusCode
	reason string
}

// errorClose is the close after an Error message of code: 1011 after
// internal, 1008 after every other code (§22.9 v29).
func errorClose(code hub.ErrCode, text string) closeRequest {
	status := websocket.StatusPolicyViolation
	if code == hub.Internal {
		status = websocket.StatusInternalError
	}
	return closeRequest{code: code, text: text, status: status, reason: code.String()}
}

// conn is one WebSocket connection to a page. Its reader runs in the HTTP
// handler goroutine, its writer and pinger in goroutines of their own. The
// fields above the line never change after register.
type conn struct {
	s       *Server
	ws      *websocket.Conn
	page    int64
	user    int64
	admin   bool
	access  string // read or edit, at the time of the upgrade
	session []byte // SHA-256 of the session token
	actor   *actor

	// ctx ends every read and write of the connection when cancelled.
	ctx    context.Context
	cancel context.CancelFunc
	// out holds the encoded messages for the writer, in actor order.
	out chan []byte

	closeOnce sync.Once
	closing   chan struct{} // closed once req is set
	req       closeRequest
	hard      bool // close without the handshake: the peer is gone or stuck
}

func newConn(s *Server, ws *websocket.Conn, sess *session, page int64, access string) *conn {
	ctx, cancel := context.WithCancel(s.relay.connCtx)
	return &conn{
		s: s, ws: ws, page: page, user: sess.user.ID, admin: sess.user.Admin, access: access,
		session: sess.tokenHash, ctx: ctx, cancel: cancel,
		out: make(chan []byte, sendQueueLen), closing: make(chan struct{}),
	}
}

// close asks the writer to end the connection with r; only the first
// request counts. It never blocks, so the actor and the HTTP handlers can
// call it.
func (c *conn) close(r closeRequest) {
	c.closeOnce.Do(func() {
		c.req = r
		close(c.closing)
	})
}

// fail ends the connection with an Error message of code.
func (c *conn) fail(code hub.ErrCode, text string) {
	c.close(errorClose(code, text))
}

// abort ends the connection at once: its writer may be stuck on a peer that
// does not read, so the close frame is only attempted.
func (c *conn) abort(reason string) {
	c.closeOnce.Do(func() {
		c.req = closeRequest{status: websocket.StatusPolicyViolation, reason: reason}
		c.hard = true
		close(c.closing)
	})
	c.cancel()
}

// send queues an encoded message without blocking. A full queue means a
// client that does not keep up: it is closed and catches up on reconnect.
func (c *conn) send(b []byte) {
	select {
	case c.out <- b:
	default:
		c.abort("send queue full")
	}
}

// serve runs the connection until it closes: the writer and the pinger in
// goroutines, the reader here. The relay has registered c.
func (c *conn) serve() {
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		c.writeLoop()
	}()
	pingerDone := make(chan struct{})
	go func() {
		defer close(pingerDone)
		c.pingLoop()
	}()
	c.readLoop()
	// A reader that ended by itself found the peer gone.
	c.closeOnce.Do(func() {
		c.req = closeRequest{status: websocket.StatusNormalClosure}
		c.hard = true
		close(c.closing)
	})
	<-writerDone
	c.cancel()
	<-pingerDone
	c.s.relay.unregister(c)
}

// readLoop reads the client messages until the connection fails or a
// message ends it. A client sends only Hello and then Pushes (§22.9).
func (c *conn) readLoop() {
	// One byte above the limit is read, so a larger message is told
	// apart from one at the limit without the library closing with 1009.
	c.ws.SetReadLimit(maxClientMessage + 1)
	helloDone := false
	for {
		typ, r, err := c.ws.Reader(c.ctx)
		if err != nil {
			return
		}
		if typ != websocket.MessageBinary {
			c.close(closeRequest{status: websocket.StatusUnsupportedData, reason: "binary frames only"})
			return
		}
		b, err := io.ReadAll(io.LimitReader(r, maxClientMessage+1))
		if err != nil {
			return
		}
		if len(b) > maxClientMessage {
			c.fail(hub.TooLarge, "message larger than 1 MiB + 64 bytes")
			return
		}
		m, err := hub.DecodeMsg(b)
		if err != nil {
			c.fail(hub.Corrupt, "undecodable message")
			return
		}
		switch m := m.(type) {
		case hub.Hello:
			if helloDone {
				c.fail(hub.Protocol, "second hello")
				return
			}
			if !c.checkDevice(m.Replica) {
				return
			}
			helloDone = true
			c.actor.post(helloMsg{c, m})
		case hub.Push:
			if !helloDone {
				c.fail(hub.Protocol, "push before hello")
				return
			}
			if c.access != accessEdit {
				c.fail(hub.Forbidden, "no edit access")
				return
			}
			c.actor.post(pushMsg{c, m})
		default:
			c.fail(hub.Protocol, m.Kind().String()+" from a client")
			return
		}
	}
}

// checkDevice checks that r is a device of the session user and records
// that it was seen (§22.9). It ends the connection and returns false
// otherwise.
func (c *conn) checkDevice(r clock.ReplicaID) bool {
	ctx, cancel := context.WithTimeout(c.ctx, dbTimeout)
	defer cancel()
	err := c.s.db.TouchDevice(ctx, r, c.user, c.s.now())
	switch {
	case err == nil:
		return true
	case errors.Is(err, store.ErrNotFound):
		c.fail(hub.Forbidden, "not a device of the user")
	default:
		c.s.log.Error("device check failed", "user", c.user, "page", c.page, "replica", r, "err", err)
		c.fail(hub.Internal, "database error")
	}
	return false
}

// writeLoop writes the queued messages in order until a close request, the
// end of the actor or a failed write.
func (c *conn) writeLoop() {
	actorDone := c.actor.done
	for {
		select {
		case b := <-c.out:
			if err := c.ws.Write(c.ctx, websocket.MessageBinary, b); err != nil {
				c.abort("write failed")
				c.finish()
				return
			}
		case <-actorDone:
			// The page closed as a whole; the next round sends why.
			c.close(c.actor.exit)
			actorDone = nil
		case <-c.closing:
			c.finish()
			return
		}
	}
}

// finish sends the Error of the close request, if any, then closes. A hard
// close skips both: the peer is gone or does not read.
func (c *conn) finish() {
	if c.hard {
		_ = c.ws.CloseNow()
		return
	}
	r := c.req
	if r.code != 0 {
		ctx, cancel := context.WithTimeout(c.ctx, errorWriteTimeout)
		err := c.ws.Write(ctx, websocket.MessageBinary, hub.Error{Code: r.code, Text: r.text}.Encode())
		cancel()
		if err != nil {
			_ = c.ws.CloseNow()
			return
		}
	}
	_ = c.ws.Close(r.status, r.reason)
}

// pingLoop checks the session and pings the peer every ping interval
// (§22.7 v29, §22.9). A missing session closes with auth; a pong that does
// not arrive in time aborts the connection.
func (c *conn) pingLoop() {
	t := time.NewTicker(c.s.timing.ping)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.closing:
			return
		case <-t.C:
		}
		ctx, cancel := context.WithTimeout(c.ctx, dbTimeout)
		_, err := c.s.db.SessionUser(ctx, c.session, c.s.now())
		cancel()
		if errors.Is(err, store.ErrNotFound) {
			c.fail(hub.Auth, "session ended")
			return
		}
		if err != nil && c.ctx.Err() == nil {
			// The next round retries; a database outage alone closes
			// nothing.
			c.s.log.Warn("session check failed", "user", c.user, "page", c.page, "err", err)
		}
		ctx, cancel = context.WithTimeout(c.ctx, c.s.timing.pong)
		err = c.ws.Ping(ctx)
		cancel()
		if err != nil {
			if c.ctx.Err() == nil {
				c.abort("ping timeout")
			}
			return
		}
	}
}

// originHost returns the host of PUBLIC_ORIGIN for the origin check of
// the WebSocket library; guard has compared the whole Origin already.
func originHost(origin string) string {
	u, err := url.Parse(origin)
	if err != nil {
		return ""
	}
	return u.Host
}

// wsPage is GET /ws/pages/{id} (§22.8 v29): session (401), access (403
// for a user without a grant, 404 for an admin and a missing page), then
// the upgrade. The checks and the registration hold accessMu shared, so an
// access change either happens before the checks or finds the connection.
func (s *Server) wsPage(w http.ResponseWriter, r *http.Request) {
	c := s.admit(w, r)
	if c == nil {
		return
	}
	s.log.Info("connection opened", "user", c.user, "page", c.page, "access", c.access)
	c.serve()
	s.log.Info("connection closed", "user", c.user, "page", c.page, "reason", c.req.reason)
}

// admit runs the checks of wsPage, upgrades and registers the connection.
// It returns nil after it answered the request.
func (s *Server) admit(w http.ResponseWriter, r *http.Request) *conn {
	s.accessMu.RLock()
	defer s.accessMu.RUnlock()
	sess, ok := s.authenticate(w, r)
	if !ok {
		return nil
	}
	// An id that is not a positive decimal integer names no page: 0 has
	// no grant and no page, so it is 403 or 404 like a missing one.
	page, _ := parseID(r.PathValue("id"))
	access, err := s.db.PageAccess(r.Context(), page, sess.user.ID, sess.user.Admin)
	switch {
	case errors.Is(err, store.ErrNotFound) && sess.user.Admin:
		notFound(w, r)
		return nil
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusForbidden, codeForbidden)
		return nil
	case err != nil:
		s.internal(w, r, err)
		return nil
	}
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{originHost(s.cfg.PublicOrigin)}})
	if err != nil {
		// Accept has answered with the library's 4xx.
		return nil
	}
	c := newConn(s, ws, sess, page, access)
	if !s.relay.register(c) {
		c.cancel()
		_ = ws.Close(websocket.StatusGoingAway, "server stopping")
		return nil
	}
	return c
}
