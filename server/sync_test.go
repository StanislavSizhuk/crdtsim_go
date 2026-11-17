package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
)

// The tests of the sync endpoint (tech.md §22.8, §22.9 v29) run the server
// behind a real listener with the in-memory DB; T30 repeats the main
// properties on PostgreSQL.

// slowTiming keeps pings and unloads out of the tests that do not test them.
var slowTiming = timing{ping: time.Hour, pong: time.Hour, idle: time.Hour}

// wsFixture is a fixture whose server listens at url, so clients can
// upgrade.
type wsFixture struct {
	*fixture
	url string
}

func newWSFixture(t *testing.T, tm timing, cfg ...func(*Config)) *wsFixture {
	t.Helper()
	f := newFixture(t)
	f.srv.timing = tm
	for _, c := range cfg {
		c(&f.srv.cfg)
	}
	ts := httptest.NewServer(f.srv)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		f.srv.relay.shutdown(ctx)
		ts.Close()
	})
	return &wsFixture{f, ts.URL}
}

// device issues a replica to the user of role, as POST /api/devices does.
func (f *wsFixture) device(role string) clock.ReplicaID {
	f.t.Helper()
	r, err := f.db.CreateDevice(f.t.Context(), f.ids[roleLogin[role]], f.clock)
	if err != nil {
		f.t.Fatal(err)
	}
	return r
}

// tokenHash returns the hash of the session cookie c.
func tokenHash(t *testing.T, c *http.Cookie) []byte {
	t.Helper()
	b, err := base64.RawURLEncoding.DecodeString(c.Value)
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256(b)
	return h[:]
}

// wsClient is a test WebSocket client: a goroutine decodes what the server
// sends into msgs and reports the error that ended the connection on end.
type wsClient struct {
	t    *testing.T
	ws   *websocket.Conn
	msgs chan hub.Msg
	end  chan error
}

// dialWS opens /ws/pages/<page> with cookie c and the right Origin. It
// returns the response status of a refused upgrade.
func (f *wsFixture) dialWS(c *http.Cookie, page string) (*wsClient, int) {
	f.t.Helper()
	return dialPage(f.t, f.url, c, page)
}

// dialPage opens /ws/pages/<page> of the server at baseURL (http://…) with
// cookie c and the right Origin. A refused upgrade returns its status,
// after checking the error code of its JSON body.
func dialPage(t *testing.T, baseURL string, c *http.Cookie, page string) (*wsClient, int) {
	t.Helper()
	h := http.Header{"Origin": {testOrigin}}
	if c != nil {
		h.Set("Cookie", c.String())
	}
	url := "ws" + strings.TrimPrefix(baseURL, "http") + "/ws/pages/" + page
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws, resp, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: h})
	if err != nil {
		if resp == nil {
			t.Fatalf("dial %s: %v", url, err)
		}
		var e struct{ Error string }
		b := new(bytes.Buffer)
		_, _ = b.ReadFrom(resp.Body)
		if resp.StatusCode != http.StatusUpgradeRequired {
			if jerr := json.Unmarshal(b.Bytes(), &e); jerr != nil || e.Error != errorCodeOf(resp.StatusCode) {
				t.Fatalf("refused upgrade: status %d, body %q", resp.StatusCode, b.String())
			}
		}
		return nil, resp.StatusCode
	}
	return startClient(t, ws), http.StatusSwitchingProtocols
}

// mustDial opens a connection that must be accepted.
func (f *wsFixture) mustDial(role, page string) *wsClient {
	f.t.Helper()
	c, status := f.dialWS(f.cookies[role], page)
	if c == nil {
		f.t.Fatalf("%s: upgrade refused with %d", role, status)
	}
	return c
}

func startClient(t *testing.T, ws *websocket.Conn) *wsClient {
	ws.SetReadLimit(16 << 20)
	c := &wsClient{t: t, ws: ws, msgs: make(chan hub.Msg, 1024), end: make(chan error, 1)}
	go func() {
		for {
			typ, b, err := ws.Read(context.Background())
			if err != nil {
				c.end <- err
				return
			}
			m, err := hub.DecodeMsg(b)
			if typ != websocket.MessageBinary || err != nil {
				c.end <- fmt.Errorf("server sent %v %x: %v", typ, b, err)
				return
			}
			c.msgs <- m
		}
	}()
	t.Cleanup(func() { _ = ws.CloseNow() })
	return c
}

// errorCodeOf is the error code of a refused upgrade.
func errorCodeOf(status int) string {
	switch status {
	case http.StatusUnauthorized:
		return codeUnauthorized
	case http.StatusForbidden:
		return codeForbidden
	case http.StatusNotFound:
		return codeNotFound
	case http.StatusInternalServerError:
		return codeInternal
	}
	return ""
}

// waitTime bounds every wait for a message; quiet is how long a client
// must hear nothing.
const (
	waitTime = 5 * time.Second
	quiet    = 150 * time.Millisecond
)

func (c *wsClient) send(m hub.Msg) {
	c.t.Helper()
	c.sendRaw(websocket.MessageBinary, m.Encode())
}

func (c *wsClient) sendRaw(typ websocket.MessageType, b []byte) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	defer cancel()
	if err := c.ws.Write(ctx, typ, b); err != nil {
		c.t.Fatalf("send: %v", err)
	}
}

// wait returns the next message, or else the error that ended the
// connection, within d; neither after d. The reader queues every message
// before it reports the end, so a queued message comes first.
func (c *wsClient) wait(d time.Duration) (hub.Msg, error) {
	select {
	case m := <-c.msgs:
		return m, nil
	default:
	}
	select {
	case m := <-c.msgs:
		return m, nil
	case err := <-c.end:
		select {
		case m := <-c.msgs:
			c.end <- err
			return m, nil
		default:
		}
		c.end <- err // the end stays visible to the next wait
		return nil, err
	case <-time.After(d):
		return nil, nil
	}
}

// next returns the next message; the connection must stay open.
func (c *wsClient) next() hub.Msg {
	c.t.Helper()
	m, err := c.wait(waitTime)
	switch {
	case err != nil:
		c.t.Fatalf("connection ended while a message was expected: %v", err)
	case m == nil:
		c.t.Fatal("no message")
	}
	return m
}

// silent checks that nothing arrives and the connection stays open.
func (c *wsClient) silent() {
	c.t.Helper()
	m, err := c.wait(quiet)
	switch {
	case err != nil:
		c.t.Fatalf("connection ended: %v", err)
	case m != nil:
		c.t.Fatalf("unexpected %s %+v", m.Kind(), m)
	}
}

// closed checks that the connection ends with an Error of code (none for
// 0) followed by a close with status, and that nothing else arrives first.
func (c *wsClient) closed(code hub.ErrCode, status websocket.StatusCode) {
	c.t.Helper()
	if code != 0 {
		m := c.next()
		e, ok := m.(hub.Error)
		if !ok || e.Code != code {
			c.t.Fatalf("got %s %+v, want error %s", m.Kind(), m, code)
		}
	}
	m, err := c.wait(waitTime)
	switch {
	case m != nil:
		c.t.Fatalf("got %s %+v, want the close", m.Kind(), m)
	case err == nil:
		c.t.Fatal("the connection stays open")
	}
	if got := websocket.CloseStatus(err); got != status {
		c.t.Fatalf("connection ended with %v (status %d), want status %d", err, got, status)
	}
}

// syncer is a hub.Client on a test connection.
type syncer struct {
	t  *testing.T
	hc *hub.Client
	c  *wsClient
}

// connect dials page as role with device r and sends the Hello and the
// pending pushes of hc; it waits for the Update that answers the Hello.
func (f *wsFixture) connect(role, page string, hc *hub.Client) *syncer {
	f.t.Helper()
	s := &syncer{t: f.t, hc: hc, c: f.mustDial(role, page)}
	msgs := hc.Connect()
	s.c.send(msgs[0])
	s.receive(hub.UpdateMsg)
	for _, m := range msgs[1:] {
		s.c.send(m)
	}
	return s
}

// receive applies the next message, which must be of kind k.
func (s *syncer) receive(k hub.MsgKind) hub.Msg {
	s.t.Helper()
	m := s.c.next()
	if m.Kind() != k {
		s.t.Fatalf("got %s %+v, want %s", m.Kind(), m, k)
	}
	out, err := s.hc.Receive(m)
	if err != nil {
		s.t.Fatalf("receive %s: %v", m.Kind(), err)
	}
	for _, o := range out {
		s.c.send(o)
	}
	return m
}

// add adds a record and sends the push.
func (s *syncer) add(name string) hub.Push {
	s.t.Helper()
	p, err := s.hc.AddRecord(0, []byte(name))
	if err != nil {
		s.t.Fatal(err)
	}
	s.c.send(p)
	return p
}

// storedValue is the value of the page as the DB holds it.
func (f *wsFixture) storedValue(id int64) []byte {
	f.t.Helper()
	p := f.db.page(id)
	snap := hub.Snapshot{Epoch: p.epoch, Seq: p.seq, Floor: p.floor, State: p.state, Log: p.log}
	page, err := hub.LoadPage(snap, hub.Limits{})
	if err != nil {
		f.t.Fatal(err)
	}
	return page.ValueBytes()
}

// T27 rows of the WebSocket endpoint (tech.md §22.12 v29): the status of
// the upgrade per role.
func TestWSAccessTable(t *testing.T) {
	tests := []struct {
		page string
		// anonymous, no grant, read, edit, admin, disabled
		want [6]int
	}{
		{"1", [6]int{401, 403, 101, 101, 101, 401}},
		{"2", [6]int{401, 403, 403, 403, 101, 401}},  // no grants
		{"99", [6]int{401, 403, 403, 403, 404, 401}}, // missing
		{"x", [6]int{401, 403, 403, 403, 404, 401}},  // not an id
		{"01", [6]int{401, 403, 403, 403, 404, 401}}, // not canonical
	}
	f := newWSFixture(t, slowTiming)
	for _, tt := range tests {
		for i, role := range roles {
			if _, status := f.dialWS(f.cookies[role], tt.page); status != tt.want[i] {
				t.Errorf("/ws/pages/%s as %s: status %d, want %d", tt.page, role, status, tt.want[i])
			}
		}
	}
	// Other paths and methods under /ws/ are 404.
	wantStatus(t, f.as(roleEdit, "GET", "/ws/pages", "", withHeader("Origin", testOrigin)), 404, codeNotFound)
	wantStatus(t, f.as(roleEdit, "POST", "/ws/pages/1", "", withHeader("Origin", testOrigin)), 404, codeNotFound)
}

// TestDevices: POST /api/devices issues ascending replicas, at most
// MaxDevices per user (§22.8).
func TestDevices(t *testing.T) {
	f := newFixture(t)
	var last uint32
	for i := range 100 {
		rec := f.as(roleNoGrant, "POST", "/api/devices", "")
		wantStatus(t, rec, 201, "")
		got := decodeJSON[struct{ Replica uint32 }](t, rec)
		if got.Replica <= last {
			t.Fatalf("device %d: replica %d after %d", i+1, got.Replica, last)
		}
		last = got.Replica
	}
	wantStatus(t, f.as(roleNoGrant, "POST", "/api/devices", ""), 409, codeDeviceLimit)
	// The limit is per user, and the body is ignored.
	wantStatus(t, f.as(roleRead, "POST", "/api/devices", `{"ignored":true}`), 201, "")
}

// TestHelloAndPush: the reply to Hello, the ack of a push, the broadcast
// to the other connections only, and the stored commit (§22.9).
func TestHelloAndPush(t *testing.T) {
	f := newWSFixture(t, slowTiming)
	a := f.connect(roleEdit, "1", hub.NewClient(f.device(roleEdit)))
	b := f.connect(roleAdmin, "1", hub.NewClient(f.device(roleAdmin)))
	// A connection without Hello gets no updates.
	quietConn := f.mustDial(roleRead, "1")

	a.add("milk")
	ack := a.receive(hub.PushAckMsg).(hub.PushAck)
	if ack.Seq != 1 {
		t.Fatalf("ack %+v, want seq 1", ack)
	}
	u := b.receive(hub.UpdateMsg).(hub.Update)
	if u.Seq != 1 || u.Full {
		t.Fatalf("update %+v, want seq 1 and not full", u)
	}
	a.c.silent() // BP: no update of its own push
	quietConn.silent()
	b.add("bread")
	b.receive(hub.PushAckMsg)
	a.receive(hub.UpdateMsg)

	if !bytes.Equal(a.hc.ValueBytes(), b.hc.ValueBytes()) || !bytes.Equal(a.hc.ValueBytes(), f.storedValue(1)) {
		t.Fatal("clients and the stored page differ")
	}
	if p := f.db.page(1); p.seq != 2 || len(p.log) != 2 {
		t.Fatalf("stored seq %d with %d log entries, want 2 and 2", p.seq, len(p.log))
	}
	// A push the page already holds is acknowledged with 0 and not stored.
	b.c.send(hub.Push{ID: 99, Delta: f.db.page(1).log[0].Delta})
	if got := b.c.next(); got != (hub.PushAck{ID: 99}) {
		t.Fatalf("got %+v, want PushAck{99, 0}", got)
	}
	if f.db.page(1).seq != 2 {
		t.Fatal("a known push was stored")
	}
	// A late client catches up with one update.
	c := f.connect(roleRead, "1", hub.NewClient(f.device(roleRead)))
	if !bytes.Equal(c.hc.ValueBytes(), a.hc.ValueBytes()) {
		t.Fatal("a new client did not catch up")
	}
}

// TestHelloDeviceCheck: the replica of a Hello must be a device of the
// session user (§22.9).
func TestHelloDeviceCheck(t *testing.T) {
	f := newWSFixture(t, slowTiming)
	for name, r := range map[string]clock.ReplicaID{
		"device of another user": f.device(roleNoGrant),
		"unknown device":         999,
	} {
		t.Run(name, func(t *testing.T) {
			c := f.mustDial(roleEdit, "1")
			c.send(hub.Hello{Replica: r})
			c.closed(hub.Forbidden, websocket.StatusPolicyViolation)
		})
	}
}

// TestProtocolErrors: what a client may not send (§22.9 v29).
func TestProtocolErrors(t *testing.T) {
	f := newWSFixture(t, slowTiming)
	r := f.device(roleEdit)
	hello := hub.Hello{Replica: r}.Encode()
	push, err := hub.NewClient(r).AddRecord(0, []byte("milk"))
	if err != nil {
		t.Fatal(err)
	}
	// Kind, ID 1 and a 3-byte length leave maxClientMessage-5 delta bytes.
	atLimit := hub.Push{ID: 1, Delta: make([]byte, maxClientMessage-5)}.Encode()
	if len(atLimit) != maxClientMessage {
		t.Fatalf("message of %d bytes, want %d", len(atLimit), maxClientMessage)
	}
	tests := []struct {
		name   string
		frames [][]byte
		code   hub.ErrCode
		status websocket.StatusCode
	}{
		{"push before hello", [][]byte{push.Encode()}, hub.Protocol, websocket.StatusPolicyViolation},
		{"second hello", [][]byte{hello, hello}, hub.Protocol, websocket.StatusPolicyViolation},
		{"server message", [][]byte{hello, hub.PushAck{ID: 1}.Encode()}, hub.Protocol, websocket.StatusPolicyViolation},
		{"undecodable", [][]byte{{0xff}}, hub.Corrupt, websocket.StatusPolicyViolation},
		{"bad delta", [][]byte{hello, hub.Push{ID: 1, Delta: []byte{1, 2, 3}}.Encode()}, hub.Corrupt, websocket.StatusPolicyViolation},
		{"message at the limit", [][]byte{hello, atLimit}, hub.Corrupt, websocket.StatusPolicyViolation},
		{"message above the limit", [][]byte{hello, append(atLimit, 0)}, hub.TooLarge, websocket.StatusPolicyViolation},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := f.mustDial(roleEdit, "1")
			for i, b := range tt.frames {
				c.sendRaw(websocket.MessageBinary, b)
				if i == 0 && b[0] == byte(hub.HelloMsg) {
					if m := c.next(); m.Kind() != hub.UpdateMsg {
						t.Fatalf("hello answered with %s", m.Kind())
					}
				}
			}
			c.closed(tt.code, tt.status)
		})
	}
	t.Run("text frame", func(t *testing.T) {
		c := f.mustDial(roleEdit, "1")
		c.sendRaw(websocket.MessageText, []byte("hello"))
		c.closed(0, websocket.StatusUnsupportedData)
	})
	if f.db.page(1).seq != 0 {
		t.Error("a refused message changed the page")
	}
}

// TestReadPushForbidden: a push on a read connection is forbidden and
// changes nothing (T30 on the memory DB).
func TestReadPushForbidden(t *testing.T) {
	f := newWSFixture(t, slowTiming)
	s := f.connect(roleRead, "1", hub.NewClient(f.device(roleRead)))
	s.add("milk")
	s.c.closed(hub.Forbidden, websocket.StatusPolicyViolation)
	if f.db.page(1).seq != 0 {
		t.Fatal("the push of a read connection was stored")
	}
}

// TestPageTooLarge: a push that would outgrow MAX_PAGE_BYTES is too_large.
func TestPageTooLarge(t *testing.T) {
	f := newWSFixture(t, slowTiming, func(c *Config) { c.MaxPageBytes = 64 })
	s := f.connect(roleEdit, "1", hub.NewClient(f.device(roleEdit)))
	s.add(strings.Repeat("x", 100))
	s.c.closed(hub.TooLarge, websocket.StatusPolicyViolation)
}

// TestCommitFailure: a failed commit never acknowledges the push, nobody
// sees it, and the page is read again (§22.9).
func TestCommitFailure(t *testing.T) {
	f := newWSFixture(t, slowTiming)
	a := f.connect(roleEdit, "1", hub.NewClient(f.device(roleEdit)))
	b := f.connect(roleAdmin, "1", hub.NewClient(f.device(roleAdmin)))
	loads := f.db.loadCount()

	f.db.setFail(errors.New("connection lost"), nil)
	a.add("milk")
	a.c.closed(hub.Internal, websocket.StatusInternalError)
	b.c.silent()
	if a.hc.PendingCount() != 1 || f.db.page(1).seq != 0 {
		t.Fatal("the failed push left the pending queue or reached the database")
	}
	if f.db.loadCount() != loads+1 {
		t.Fatalf("%d loads after the failed commit, want %d", f.db.loadCount(), loads+1)
	}

	// The page in memory went back to the stored one: b still works and a
	// reconnects and stores its push.
	f.db.setFail(nil, nil)
	b.add("bread")
	b.receive(hub.PushAckMsg)
	a = f.connect(roleEdit, "1", a.hc)
	a.receive(hub.PushAckMsg)
	b.receive(hub.UpdateMsg)
	if a.hc.PendingCount() != 0 || !bytes.Equal(a.hc.ValueBytes(), b.hc.ValueBytes()) ||
		!bytes.Equal(a.hc.ValueBytes(), f.storedValue(1)) {
		t.Fatal("the clients did not converge after the database came back")
	}
}

// TestReloadFailure: when the page cannot be read again, every connection
// of the page gets internal, and the next one loads it (§22.9 v29).
func TestReloadFailure(t *testing.T) {
	f := newWSFixture(t, slowTiming)
	a := f.connect(roleEdit, "1", hub.NewClient(f.device(roleEdit)))
	b := f.connect(roleAdmin, "1", hub.NewClient(f.device(roleAdmin)))
	other := f.connect(roleAdmin, "2", hub.NewClient(f.device(roleAdmin)))
	f.db.setFail(errors.New("connection lost"), errors.New("connection lost"))
	a.add("milk")
	a.c.closed(hub.Internal, websocket.StatusInternalError)
	b.c.closed(hub.Internal, websocket.StatusInternalError)
	other.c.silent()

	f.db.setFail(nil, nil)
	a = f.connect(roleEdit, "1", a.hc)
	a.receive(hub.PushAckMsg)
	if a.hc.PendingCount() != 0 || !bytes.Equal(a.hc.ValueBytes(), f.storedValue(1)) {
		t.Fatal("the push was not stored after the database came back")
	}
}

// TestPageDeleted: deleting a page closes its connections with page_gone.
func TestPageDeleted(t *testing.T) {
	f := newWSFixture(t, slowTiming)
	a := f.connect(roleEdit, "1", hub.NewClient(f.device(roleEdit)))
	b := f.mustDial(roleRead, "1") // before its Hello
	other := f.connect(roleAdmin, "2", hub.NewClient(f.device(roleAdmin)))
	wantStatus(t, f.as(roleAdmin, "DELETE", "/api/pages/1", ""), 204, "")
	a.c.closed(hub.PageGone, websocket.StatusPolicyViolation)
	b.closed(hub.PageGone, websocket.StatusPolicyViolation)
	other.c.silent()
	if _, status := f.dialWS(f.cookies[roleAdmin], "1"); status != 404 {
		t.Fatalf("upgrade to a deleted page: %d, want 404", status)
	}
}

// TestGrantChanges: a grant change closes the user's connections to the
// page, with forbidden when the access shrinks (§22.7).
func TestGrantChanges(t *testing.T) {
	grant := func(f *wsFixture, role, access string) {
		f.t.Helper()
		path := fmt.Sprintf("/api/pages/1/grants/%d", f.ids[roleLogin[role]])
		if access == "" {
			wantStatus(f.t, f.as(roleAdmin, "DELETE", path, ""), 204, "")
		} else {
			wantStatus(f.t, f.as(roleAdmin, "PUT", path, fmt.Sprintf(`{"access":%q}`, access)), 204, "")
		}
	}
	tests := []struct {
		role, access string
		code         hub.ErrCode
		status       websocket.StatusCode
	}{
		{roleRead, "", hub.Forbidden, websocket.StatusPolicyViolation},
		{roleEdit, "", hub.Forbidden, websocket.StatusPolicyViolation},
		{roleEdit, accessRead, hub.Forbidden, websocket.StatusPolicyViolation},
		{roleRead, accessEdit, 0, websocket.StatusNormalClosure},
		{roleRead, accessRead, 0, websocket.StatusNormalClosure},
		{roleEdit, accessEdit, 0, websocket.StatusNormalClosure},
	}
	for _, tt := range tests {
		t.Run(tt.role+" to "+tt.access, func(t *testing.T) {
			f := newWSFixture(t, slowTiming)
			s := f.connect(tt.role, "1", hub.NewClient(f.device(tt.role)))
			admin := f.connect(roleAdmin, "1", hub.NewClient(f.device(roleAdmin)))
			grant(f, tt.role, tt.access)
			s.c.closed(tt.code, tt.status)
			admin.c.silent()
		})
	}
	t.Run("grant of an admin or of another page", func(t *testing.T) {
		f := newWSFixture(t, slowTiming)
		admin := f.connect(roleAdmin, "1", hub.NewClient(f.device(roleAdmin)))
		s := f.connect(roleEdit, "1", hub.NewClient(f.device(roleEdit)))
		grant(f, roleAdmin, accessRead)
		wantStatus(t, f.as(roleAdmin, "PUT", fmt.Sprintf("/api/pages/2/grants/%d", f.ids["carol"]), `{"access":"read"}`), 204, "")
		admin.c.silent()
		s.c.silent()
		admin.add("milk")
		admin.receive(hub.PushAckMsg)
	})
}

// TestUserChanges: a disable, a delete or a password change closes the
// user's connections with auth, except those of the session that changed
// its own password; logout closes the connections of its session (§22.7).
func TestUserChanges(t *testing.T) {
	for _, tt := range []struct{ name, method, body string }{
		{"disable", "PATCH", `{"disabled":true}`},
		{"delete", "DELETE", ""},
		{"password", "PATCH", `{"password":"set by the admin"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newWSFixture(t, slowTiming)
			s := f.connect(roleEdit, "1", hub.NewClient(f.device(roleEdit)))
			bob := f.connect(roleRead, "1", hub.NewClient(f.device(roleRead)))
			wantStatus(t, f.as(roleAdmin, tt.method, fmt.Sprintf("/api/users/%d", f.ids["carol"]), tt.body), 204, "")
			s.c.closed(hub.Auth, websocket.StatusPolicyViolation)
			bob.c.silent()
		})
	}
	t.Run("own password", func(t *testing.T) {
		f := newWSFixture(t, slowTiming)
		r := f.device(roleEdit)
		kept := f.connect(roleEdit, "1", hub.NewClient(r))
		dropped, _ := f.dialWS(f.session(f.ids["carol"], 0xC1), "1")
		body := fmt.Sprintf(`{"old":%q,"new":"carol new password"}`, testPassword)
		wantStatus(t, f.as(roleEdit, "POST", "/api/me/password", body), 204, "")
		dropped.closed(hub.Auth, websocket.StatusPolicyViolation)
		kept.c.silent()
	})
	t.Run("logout", func(t *testing.T) {
		f := newWSFixture(t, slowTiming)
		other := f.session(f.ids["carol"], 0xC1)
		gone := f.connect(roleEdit, "1", hub.NewClient(f.device(roleEdit)))
		kept, _ := f.dialWS(other, "1")
		wantStatus(t, f.as(roleEdit, "POST", "/api/logout", ""), 204, "")
		gone.c.closed(hub.Auth, websocket.StatusPolicyViolation)
		kept.silent()
	})
}

// TestAdminFlagChanges: a change of the admin flag is an access change of
// every connection of the user (§22.7 v29).
func TestAdminFlagChanges(t *testing.T) {
	alice := func(f *wsFixture) string { return fmt.Sprintf("/api/users/%d", f.ids["alice"]) }
	t.Run("demotion", func(t *testing.T) {
		f := newWSFixture(t, slowTiming)
		wantStatus(t, f.as(roleAdmin, "PATCH", alice(f), `{"admin":true}`), 204, "")
		// Grants of an admin are ignored but kept: after the demotion
		// alice has edit on page 1 and nothing on page 2.
		wantStatus(t, f.as(roleAdmin, "PUT", fmt.Sprintf("/api/pages/1/grants/%d", f.ids["alice"]), `{"access":"edit"}`), 204, "")
		r := f.device(roleNoGrant)
		keepsEdit := f.connect(roleNoGrant, "1", hub.NewClient(r))
		losesAll := f.connect(roleNoGrant, "2", hub.NewClient(r))
		keepsEdit.c.silent()
		wantStatus(t, f.as(roleAdmin, "PATCH", alice(f), `{"admin":false}`), 204, "")
		keepsEdit.c.closed(0, websocket.StatusNormalClosure)
		losesAll.c.closed(hub.Forbidden, websocket.StatusPolicyViolation)
	})
	t.Run("promotion", func(t *testing.T) {
		f := newWSFixture(t, slowTiming)
		s := f.connect(roleRead, "1", hub.NewClient(f.device(roleRead)))
		wantStatus(t, f.as(roleAdmin, "PATCH", fmt.Sprintf("/api/users/%d", f.ids["bob"]), `{"admin":true}`), 204, "")
		s.c.closed(0, websocket.StatusNormalClosure)
	})
	t.Run("unchanged flag", func(t *testing.T) {
		f := newWSFixture(t, slowTiming)
		s := f.connect(roleRead, "1", hub.NewClient(f.device(roleRead)))
		wantStatus(t, f.as(roleAdmin, "PATCH", fmt.Sprintf("/api/users/%d", f.ids["bob"]), `{"admin":false}`), 204, "")
		s.c.silent()
	})
}

// TestSessionCheck: every ping interval a connection reads its session
// again; a session deleted elsewhere closes it with auth (§22.7 v29).
func TestSessionCheck(t *testing.T) {
	f := newWSFixture(t, timing{ping: 30 * time.Millisecond, pong: time.Second, idle: time.Hour})
	s := f.connect(roleEdit, "1", hub.NewClient(f.device(roleEdit)))
	bob := f.connect(roleRead, "1", hub.NewClient(f.device(roleRead)))
	if err := f.db.DeleteSession(t.Context(), tokenHash(t, f.cookies[roleEdit])); err != nil {
		t.Fatal(err)
	}
	s.c.closed(hub.Auth, websocket.StatusPolicyViolation)
	bob.c.silent()
}

// TestPingTimeout: a peer that answers no ping is dropped (§22.9).
func TestPingTimeout(t *testing.T) {
	f := newWSFixture(t, timing{ping: 30 * time.Millisecond, pong: 60 * time.Millisecond, idle: time.Hour})
	h := http.Header{"Origin": {testOrigin}, "Cookie": {f.cookies[roleEdit].String()}}
	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	defer cancel()
	ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(f.url, "http")+"/ws/pages/1", &websocket.DialOptions{HTTPHeader: h})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	// Without a read, the client answers no ping.
	waitFor(t, func() bool { return f.srv.relay.count() == 1 })
	waitFor(t, func() bool { return f.srv.relay.count() == 0 })
	if _, _, err := ws.Read(ctx); err == nil {
		t.Fatal("the connection is still open")
	}
}

// TestIdleUnload: a page without connections is unloaded after the idle
// time and read again by the next connection (§22.2).
func TestIdleUnload(t *testing.T) {
	f := newWSFixture(t, timing{ping: time.Hour, pong: time.Hour, idle: 30 * time.Millisecond})
	hc := hub.NewClient(f.device(roleEdit))
	s := f.connect(roleEdit, "1", hc)
	s.add("milk")
	s.receive(hub.PushAckMsg)
	loads := f.db.loadCount()
	_ = s.c.ws.Close(websocket.StatusNormalClosure, "")
	waitFor(t, func() bool { return f.srv.relay.actorCount() == 0 })
	s = f.connect(roleEdit, "1", hc)
	if f.db.loadCount() != loads+1 {
		t.Fatalf("%d loads, want %d", f.db.loadCount(), loads+1)
	}
	s.add("bread")
	if ack := s.receive(hub.PushAckMsg).(hub.PushAck); ack.Seq != 2 {
		t.Fatalf("ack %+v after the reload, want seq 2", ack)
	}
}

// TestShutdownClosesConnections: Run closes every WebSocket connection with
// 1001 when it stops (§22.2 v29).
func TestShutdownClosesConnections(t *testing.T) {
	f := newFixture(t)
	f.srv.timing = slowTiming
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.srv.Run(ctx, ln) }()
	wf := &wsFixture{fixture: f, url: "http://" + ln.Addr().String()}
	s := wf.connect(roleEdit, "1", hub.NewClient(wf.device(roleEdit)))
	cancel()
	s.c.closed(0, websocket.StatusGoingAway)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(ShutdownTimeout):
		t.Fatal("Run did not return")
	}
}

// TestSendQueueOverflow: a full writer queue aborts the connection instead
// of blocking the actor (§22.2).
func TestSendQueueOverflow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	c := &conn{ctx: ctx, cancel: cancel, out: make(chan []byte, sendQueueLen), closing: make(chan struct{})}
	for range sendQueueLen {
		c.send([]byte{1})
	}
	select {
	case <-c.closing:
		t.Fatal("a queue at its limit closed the connection")
	default:
	}
	c.send([]byte{1})
	select {
	case <-c.closing:
	default:
		t.Fatal("a full queue did not close the connection")
	}
	if !c.hard || ctx.Err() == nil || c.req.status != websocket.StatusPolicyViolation {
		t.Fatalf("close %+v, hard %v: want an abort with 1008", c.req, c.hard)
	}
}

// waitFor polls cond until it holds or the wait times out.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(waitTime); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
	}
}

// count returns the number of open connections, for tests.
func (r *relay) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.conns)
}

// actorCount returns the number of loaded pages, for tests.
func (r *relay) actorCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.actors)
}
