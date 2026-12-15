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

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/repl/hub"
	"github.com/StanislavSizhuk/crdtsim_go/server/store"
)

const (
	maxClientMessage  = 1<<20 + 64
	sendQueueLen      = 256
	errorWriteTimeout = 5 * time.Second
	dbTimeout         = 10 * time.Second
)

type timing struct {
	ping time.Duration
	pong time.Duration
	idle time.Duration
}

var defaultTiming = timing{ping: 30 * time.Second, pong: 60 * time.Second, idle: 10 * time.Minute}

func accessRank(a string) int {
	switch a {
	case accessEdit:
		return 2
	case accessRead:
		return 1
	}
	return 0
}

type closeRequest struct {
	code   hub.ErrCode
	text   string
	status websocket.StatusCode
	reason string
}

func errorClose(code hub.ErrCode, text string) closeRequest {
	status := websocket.StatusPolicyViolation
	if code == hub.Internal {
		status = websocket.StatusInternalError
	}
	return closeRequest{code: code, text: text, status: status, reason: code.String()}
}

type conn struct {
	s       *Server
	ws      *websocket.Conn
	page    int64
	user    int64
	admin   bool
	access  string
	session []byte
	actor   *actor

	ctx    context.Context
	cancel context.CancelFunc
	out    chan []byte

	closeOnce sync.Once
	closing   chan struct{}
	req       closeRequest
	hard      bool
}

func newConn(s *Server, ws *websocket.Conn, sess *session, page int64, access string) *conn {
	ctx, cancel := context.WithCancel(s.relay.connCtx)
	return &conn{
		s: s, ws: ws, page: page, user: sess.user.ID, admin: sess.user.Admin, access: access,
		session: sess.tokenHash, ctx: ctx, cancel: cancel,
		out: make(chan []byte, sendQueueLen), closing: make(chan struct{}),
	}
}

func (c *conn) close(r closeRequest) {
	c.closeOnce.Do(func() {
		c.req = r
		close(c.closing)
	})
}

func (c *conn) fail(code hub.ErrCode, text string) {
	c.close(errorClose(code, text))
}

func (c *conn) abort(reason string) {
	c.closeOnce.Do(func() {
		c.req = closeRequest{status: websocket.StatusPolicyViolation, reason: reason}
		c.hard = true
		close(c.closing)
	})
	c.cancel()
}

func (c *conn) send(b []byte) {
	select {
	case c.out <- b:
	default:
		c.abort("send queue full")
	}
}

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
	// a reader that ended by itself found the peer gone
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

func (c *conn) readLoop() {
	// read one byte over the limit so a larger message is told apart from one at
	// the limit without the library closing with 1009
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
			// the page closed as a whole; the next round sends why
			c.close(c.actor.exit)
			actorDone = nil
		case <-c.closing:
			c.finish()
			return
		}
	}
}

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
			// the next round retries; a database outage alone closes nothing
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

func originHost(origin string) string {
	u, err := url.Parse(origin)
	if err != nil {
		return ""
	}
	return u.Host
}

func (s *Server) wsPage(w http.ResponseWriter, r *http.Request) {
	c := s.admit(w, r)
	if c == nil {
		return
	}
	s.log.Info("connection opened", "user", c.user, "page", c.page, "access", c.access)
	c.serve()
	s.log.Info("connection closed", "user", c.user, "page", c.page, "reason", c.req.reason)
}

func (s *Server) admit(w http.ResponseWriter, r *http.Request) *conn {
	s.accessMu.RLock()
	defer s.accessMu.RUnlock()
	sess, ok := s.authenticate(w, r)
	if !ok {
		return nil
	}
	// an id that isn't a positive decimal names no page: 403 or 404 like a
	// missing one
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
