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

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/repl/hub"
)

var slowTiming = timing{ping: time.Hour, pong: time.Hour, idle: time.Hour}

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

func (f *wsFixture) device(role string) clock.ReplicaID {
	f.t.Helper()
	r, err := f.db.CreateDevice(f.t.Context(), f.ids[roleLogin[role]], f.clock)
	if err != nil {
		f.t.Fatal(err)
	}
	return r
}

func tokenHash(t *testing.T, c *http.Cookie) []byte {
	t.Helper()
	b, err := base64.RawURLEncoding.DecodeString(c.Value)
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256(b)
	return h[:]
}

type wsClient struct {
	t    *testing.T
	ws   *websocket.Conn
	msgs chan hub.Msg
	end  chan error
}

func (f *wsFixture) dialWS(c *http.Cookie, page string) (*wsClient, int) {
	f.t.Helper()
	return dialPage(f.t, f.url, c, page)
}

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

type syncer struct {
	t  *testing.T
	hc *hub.Client
	c  *wsClient
}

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

func (s *syncer) add(name string) hub.Push {
	s.t.Helper()
	p, err := s.hc.AddRecord(0, []byte(name))
	if err != nil {
		s.t.Fatal(err)
	}
	s.c.send(p)
	return p
}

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

func TestWSAccessTable(t *testing.T) {
	tests := []struct {
		page string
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
	wantStatus(t, f.as(roleEdit, "GET", "/ws/pages", "", withHeader("Origin", testOrigin)), 404, codeNotFound)
	wantStatus(t, f.as(roleEdit, "POST", "/ws/pages/1", "", withHeader("Origin", testOrigin)), 404, codeNotFound)
}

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
	wantStatus(t, f.as(roleRead, "POST", "/api/devices", `{"ignored":true}`), 201, "")
}

func TestHelloAndPush(t *testing.T) {
	f := newWSFixture(t, slowTiming)
	a := f.connect(roleEdit, "1", hub.NewClient(f.device(roleEdit)))
	b := f.connect(roleAdmin, "1", hub.NewClient(f.device(roleAdmin)))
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
	a.c.silent()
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
	b.c.send(hub.Push{ID: 99, Delta: f.db.page(1).log[0].Delta})
	if got := b.c.next(); got != (hub.PushAck{ID: 99}) {
		t.Fatalf("got %+v, want PushAck{99, 0}", got)
	}
	if f.db.page(1).seq != 2 {
		t.Fatal("a known push was stored")
	}
	c := f.connect(roleRead, "1", hub.NewClient(f.device(roleRead)))
	if !bytes.Equal(c.hc.ValueBytes(), a.hc.ValueBytes()) {
		t.Fatal("a new client did not catch up")
	}
}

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

func TestProtocolErrors(t *testing.T) {
	f := newWSFixture(t, slowTiming)
	r := f.device(roleEdit)
	hello := hub.Hello{Replica: r}.Encode()
	push, err := hub.NewClient(r).AddRecord(0, []byte("milk"))
	if err != nil {
		t.Fatal(err)
	}
	// kind, ID 1 and a 3-byte length leave maxClientMessage-5 delta bytes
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

func TestReadPushForbidden(t *testing.T) {
	f := newWSFixture(t, slowTiming)
	s := f.connect(roleRead, "1", hub.NewClient(f.device(roleRead)))
	s.add("milk")
	s.c.closed(hub.Forbidden, websocket.StatusPolicyViolation)
	if f.db.page(1).seq != 0 {
		t.Fatal("the push of a read connection was stored")
	}
}

func TestPageTooLarge(t *testing.T) {
	f := newWSFixture(t, slowTiming, func(c *Config) { c.MaxPageBytes = 64 })
	s := f.connect(roleEdit, "1", hub.NewClient(f.device(roleEdit)))
	s.add(strings.Repeat("x", 100))
	s.c.closed(hub.TooLarge, websocket.StatusPolicyViolation)
}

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

func TestPageDeleted(t *testing.T) {
	f := newWSFixture(t, slowTiming)
	a := f.connect(roleEdit, "1", hub.NewClient(f.device(roleEdit)))
	b := f.mustDial(roleRead, "1")
	other := f.connect(roleAdmin, "2", hub.NewClient(f.device(roleAdmin)))
	wantStatus(t, f.as(roleAdmin, "DELETE", "/api/pages/1", ""), 204, "")
	a.c.closed(hub.PageGone, websocket.StatusPolicyViolation)
	b.closed(hub.PageGone, websocket.StatusPolicyViolation)
	other.c.silent()
	if _, status := f.dialWS(f.cookies[roleAdmin], "1"); status != 404 {
		t.Fatalf("upgrade to a deleted page: %d, want 404", status)
	}
}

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

func TestAdminFlagChanges(t *testing.T) {
	alice := func(f *wsFixture) string { return fmt.Sprintf("/api/users/%d", f.ids["alice"]) }
	t.Run("demotion", func(t *testing.T) {
		f := newWSFixture(t, slowTiming)
		wantStatus(t, f.as(roleAdmin, "PATCH", alice(f), `{"admin":true}`), 204, "")
		// grants of an admin are ignored but kept: after the demotion alice has edit
		// on page 1 and nothing on page 2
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
	// without a read, the client answers no ping
	waitFor(t, func() bool { return f.srv.relay.count() == 1 })
	waitFor(t, func() bool { return f.srv.relay.count() == 0 })
	if _, _, err := ws.Read(ctx); err == nil {
		t.Fatal("the connection is still open")
	}
}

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

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(waitTime); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
	}
}

func (r *relay) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.conns)
}

func (r *relay) actorCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.actors)
}
