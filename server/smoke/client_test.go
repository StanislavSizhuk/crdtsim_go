//go:build smoke

package smoke

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
)

const (
	// baseURL is Caddy of the smoke stack, seen from inside its network
	// namespace; origin is the PUBLIC_ORIGIN of DOMAIN=localhost.
	baseURL = "https://localhost"
	origin  = "https://localhost"
	// adminLogin is the admin that make deploy-smoke creates with
	// crdtserver admin create; its password is the file admin_password.
	adminLogin    = "smoke"
	sessionCookie = "sid"
	// waitTime bounds every request and every wait for the devices.
	waitTime = 20 * time.Second
)

// saved is the state one phase hands on to the next in state.json.
type saved struct {
	Sessions    map[string]string      `json:"sessions"` // login → session token
	Users       map[string]int64       `json:"users"`    // login → user id
	Page        int64                  `json:"page"`
	Devices     map[string]savedDevice `json:"devices"`      // name → device
	BackupValue []byte                 `json:"backup_value"` // the page value of the backup
	AfterBackup []string               `json:"after_backup"` // names of the records added after it
}

// savedDevice is a browser profile between phases: its user and its client.
type savedDevice struct {
	Login  string `json:"login"`
	Client []byte `json:"client"` // hub.Client.Save()
}

// stack is the view of the smoke stack in one phase.
type stack struct {
	t    *testing.T
	dir  string
	http *http.Client
	st   saved
}

// newStack trusts only the root certificate of Caddy's local CA. The first
// phase starts a fresh state; the others load the state of the last one.
func newStack(t *testing.T, first bool) *stack {
	t.Helper()
	dir := os.Getenv("SMOKE_DIR")
	if dir == "" {
		t.Fatal("SMOKE_DIR is not set; run make deploy-smoke")
	}
	pem, err := os.ReadFile(filepath.Join(dir, "root.crt"))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("root.crt holds no certificate")
	}
	// HTTP/1.1 only, since the WebSocket upgrade needs it; no proxy, since
	// localhost is Caddy here. No client timeout: coder/websocket refuses
	// one, so every request has a context deadline instead.
	tr := &http.Transport{Proxy: nil, TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	s := &stack{t: t, dir: dir, http: &http.Client{Transport: tr}}
	t.Cleanup(tr.CloseIdleConnections)
	if first {
		s.st = saved{Sessions: map[string]string{}, Users: map[string]int64{}, Devices: map[string]savedDevice{}}
		return s
	}
	b, err := os.ReadFile(s.statePath())
	if err != nil {
		t.Fatalf("the state of the last phase: %v", err)
	}
	if err := json.Unmarshal(b, &s.st); err != nil {
		t.Fatal(err)
	}
	return s
}

func (s *stack) statePath() string { return filepath.Join(s.dir, "state.json") }

// save writes the state with the clients of ds for the next phase.
func (s *stack) save(ds ...*device) {
	s.t.Helper()
	for _, d := range ds {
		s.st.Devices[d.name] = savedDevice{Login: d.login, Client: d.hc.Save()}
	}
	b, err := json.MarshalIndent(s.st, "", "  ")
	if err != nil {
		s.t.Fatal(err)
	}
	if err := os.WriteFile(s.statePath(), b, 0o600); err != nil {
		s.t.Fatal(err)
	}
}

// request builds an API request as the web client sends it (§22.7, §22.8).
func (s *stack) request(ctx context.Context, method, path, login string, body any) *http.Request {
	s.t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			s.t.Fatal(err)
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, baseURL+path, r)
	if err != nil {
		s.t.Fatal(err)
	}
	if method != http.MethodGet {
		req.Header.Set("Origin", origin)
		req.Header.Set("Content-Type", "application/json")
	}
	if login != "" {
		req.AddCookie(&http.Cookie{Name: sessionCookie, Value: s.session(login)})
	}
	return req
}

func (s *stack) session(login string) string {
	s.t.Helper()
	tok, ok := s.st.Sessions[login]
	if !ok {
		s.t.Fatalf("%s has not logged in", login)
	}
	return tok
}

// must sends a request as login (none for "") that must answer want and
// decodes the body into v.
func (s *stack) must(want int, method, path, login string, body, v any) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	defer cancel()
	resp, err := s.http.Do(s.request(ctx, method, path, login, body))
	if err != nil {
		s.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != want {
		s.t.Fatalf("%s %s: status %d, want %d; body %s", method, path, resp.StatusCode, want, b)
	}
	if v != nil {
		if err := json.Unmarshal(b, v); err != nil {
			s.t.Fatalf("%s %s: %v", method, path, err)
		}
	}
}

// login logs in over HTTPS and keeps the session token.
func (s *stack) login(login, password string) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	defer cancel()
	body := map[string]string{"login": login, "password": password}
	resp, err := s.http.Do(s.request(ctx, http.MethodPost, "/api/login", "", body))
	if err != nil {
		s.t.Fatal(err)
	}
	resp.Body.Close()
	for _, c := range resp.Cookies() {
		if c.Name == sessionCookie && c.Value != "" && resp.StatusCode == http.StatusNoContent {
			s.st.Sessions[login] = c.Value
			return
		}
	}
	s.t.Fatalf("login %s: status %d without a session", login, resp.StatusCode)
}

// adminPassword reads the first line of admin_password, as crdtserver admin
// create did.
func (s *stack) adminPassword() string {
	s.t.Helper()
	b, err := os.ReadFile(filepath.Join(s.dir, "admin_password"))
	if err != nil {
		s.t.Fatal(err)
	}
	pw, _, _ := strings.Cut(string(b), "\n")
	return pw
}

// createUser creates a user with a random password as the admin, then logs
// the user in.
func (s *stack) createUser(login string) {
	s.t.Helper()
	var pw [18]byte
	_, _ = rand.Read(pw[:])
	password := base64.RawURLEncoding.EncodeToString(pw[:])
	var u struct {
		ID int64 `json:"id"`
	}
	s.must(http.StatusCreated, http.MethodPost, "/api/users", adminLogin,
		map[string]any{"login": login, "password": password}, &u)
	s.st.Users[login] = u.ID
	s.login(login, password)
}

func (s *stack) grantPath(login string) string {
	return fmt.Sprintf("/api/pages/%d/grants/%d", s.st.Page, s.st.Users[login])
}

// device is one browser profile: a hub.Client with the replica that
// POST /api/devices issued, and its connection while online.
type device struct {
	s     *stack
	name  string
	login string
	hc    *hub.Client
	c     *conn // nil while offline
}

// newDevice registers a new device of login, as the first login in a
// browser profile does (§22.10).
func (s *stack) newDevice(name, login string) *device {
	s.t.Helper()
	var r struct {
		Replica uint32 `json:"replica"`
	}
	s.must(http.StatusCreated, http.MethodPost, "/api/devices", login, nil, &r)
	return &device{s: s, name: name, login: login, hc: hub.NewClient(clock.ReplicaID(r.Replica))}
}

// loadDevice brings back a device that the last phase saved.
func (s *stack) loadDevice(name string) *device {
	s.t.Helper()
	sd, ok := s.st.Devices[name]
	if !ok {
		s.t.Fatalf("the last phase saved no device %s", name)
	}
	hc, err := hub.LoadClient(sd.Client)
	if err != nil {
		s.t.Fatalf("device %s: %v", name, err)
	}
	return &device{s: s, name: name, login: sd.Login, hc: hc}
}

// online opens the page's connection and sends what Connect returns, the
// Hello and the pending pushes, as the web client does. It returns the
// status of a refused upgrade, 101 on success.
func (d *device) online() int {
	d.s.t.Helper()
	c, status := d.dial()
	if c == nil {
		return status
	}
	d.c = c
	for _, m := range d.hc.Connect() {
		c.send(m)
	}
	return status
}

func (d *device) mustOnline() {
	d.s.t.Helper()
	if status := d.online(); status != http.StatusSwitchingProtocols {
		d.s.t.Fatalf("%s: upgrade refused with %d", d.name, status)
	}
}

// offline drops the connection; messages in flight are lost both ways.
func (d *device) offline() {
	_ = d.c.ws.CloseNow()
	d.c = nil
}

// edit runs a local edit and sends its push while online.
func (d *device) edit(f func(hc *hub.Client) (hub.Push, error)) {
	d.s.t.Helper()
	p, err := f(d.hc)
	if err != nil {
		d.s.t.Fatalf("%s: %v", d.name, err)
	}
	if d.c != nil {
		d.c.send(p)
	}
}

// hello is the Hello the device would send now: its epoch and position.
func (d *device) hello() hub.Hello {
	return d.hc.Connect()[0].(hub.Hello)
}

// names returns the record names in list order.
func (d *device) names() []string {
	var out []string
	for _, id := range d.hc.Records() {
		v, _ := d.hc.Field(id, "name")
		out = append(out, string(v))
	}
	return out
}

func (d *device) String() string {
	h := d.hello()
	return fmt.Sprintf("%s(online %t, epoch %d, seq %d, pending %d, records %q)",
		d.name, d.c != nil, h.Epoch, h.After, d.hc.PendingCount(), d.names())
}

func add(name string) func(hc *hub.Client) (hub.Push, error) {
	return func(hc *hub.Client) (hub.Push, error) { return hc.AddRecord(len(hc.Records()), []byte(name)) }
}

func editField(pos int, field, v string) func(hc *hub.Client) (hub.Push, error) {
	return func(hc *hub.Client) (hub.Push, error) {
		return hc.EditField(hc.Records()[pos], field, []byte(v))
	}
}

func move(from, to int) func(hc *hub.Client) (hub.Push, error) {
	return func(hc *hub.Client) (hub.Push, error) { return hc.MoveRecord(from, to) }
}

// settle applies what the online devices receive and sends their answers
// until cond holds.
func settle(t *testing.T, cond func() bool, ds ...*device) {
	t.Helper()
	deadline := time.Now().Add(waitTime)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("the devices did not settle: %v", ds)
		}
		for _, d := range ds {
			if d.c == nil {
				continue
			}
			m, err := d.c.wait(10 * time.Millisecond)
			if err != nil {
				t.Fatalf("%s: connection ended: %v", d.name, err)
			}
			if m == nil {
				continue
			}
			out, err := d.hc.Receive(m)
			if err != nil {
				t.Fatalf("%s: receive %s: %v", d.name, m.Kind(), err)
			}
			for _, o := range out {
				d.c.send(o)
			}
		}
	}
}

// synced holds once the device has its first full Update.
func synced(d *device) func() bool { return d.hc.Synced }

// acked holds once the server has acknowledged every push of the device.
func acked(d *device) func() bool {
	return func() bool { return d.hc.Synced() && d.hc.PendingCount() == 0 }
}

// converged holds when every device is synced, waits for no ack, and has
// the value of the first one.
func converged(ds ...*device) func() bool {
	return func() bool {
		for _, d := range ds {
			if !acked(d)() || !bytes.Equal(d.hc.ValueBytes(), ds[0].hc.ValueBytes()) {
				return false
			}
		}
		return true
	}
}

// conn is a WebSocket connection of a device: a goroutine decodes what the
// server sends into msgs and reports the error that ended it on end.
type conn struct {
	t    *testing.T
	ws   *websocket.Conn
	msgs chan hub.Msg
	end  chan error
}

// dial opens the page's connection through Caddy with the device's
// session. It returns the status of a refused upgrade.
func (d *device) dial() (*conn, int) {
	t := d.s.t
	t.Helper()
	h := http.Header{"Origin": {origin}}
	h.Set("Cookie", (&http.Cookie{Name: sessionCookie, Value: d.s.session(d.login)}).String())
	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	defer cancel()
	url := fmt.Sprintf("wss://localhost/ws/pages/%d", d.s.st.Page)
	ws, resp, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPClient: d.s.http, HTTPHeader: h})
	if err != nil {
		if resp == nil {
			t.Fatalf("%s: dial %s: %v", d.name, url, err)
		}
		return nil, resp.StatusCode
	}
	ws.SetReadLimit(16 << 20)
	c := &conn{t: t, ws: ws, msgs: make(chan hub.Msg, 1024), end: make(chan error, 1)}
	go func() {
		for {
			typ, b, err := ws.Read(context.Background())
			if err != nil {
				c.end <- err
				return
			}
			m, err := hub.DecodeMsg(b)
			if typ != websocket.MessageBinary || err != nil {
				c.end <- fmt.Errorf("the server sent %v %x: %v", typ, b, err)
				return
			}
			c.msgs <- m
		}
	}()
	t.Cleanup(func() { _ = ws.CloseNow() })
	return c, http.StatusSwitchingProtocols
}

func (c *conn) send(m hub.Msg) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	defer cancel()
	if err := c.ws.Write(ctx, websocket.MessageBinary, m.Encode()); err != nil {
		c.t.Fatalf("send %s: %v", m.Kind(), err)
	}
}

// wait returns the next message, or else the error that ended the
// connection, within d; neither after d. The reader queues every message
// before it reports the end, so a queued message comes first.
func (c *conn) wait(d time.Duration) (hub.Msg, error) {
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

// closed checks that the next message is an Error with code, followed by a
// close with status.
func (c *conn) closed(code hub.ErrCode, status websocket.StatusCode) {
	c.t.Helper()
	m, err := c.wait(waitTime)
	if err != nil || m == nil {
		c.t.Fatalf("got %v, %v; want error %s", m, err, code)
	}
	if e, ok := m.(hub.Error); !ok || e.Code != code {
		c.t.Fatalf("got %s %+v, want error %s", m.Kind(), m, code)
	}
	m, err = c.wait(waitTime)
	switch {
	case m != nil:
		c.t.Fatalf("got %s %+v, want the close", m.Kind(), m)
	case err == nil:
		c.t.Fatal("the connection stays open")
	}
	if got := websocket.CloseStatus(err); got != status {
		c.t.Fatalf("the connection ended with %v (status %d), want status %d", err, got, status)
	}
}
