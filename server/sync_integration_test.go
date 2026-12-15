//go:build integration

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/repl/hub"
	"github.com/StanislavSizhuk/crdtsim_go/server/store"
	"github.com/StanislavSizhuk/crdtsim_go/server/store/storetest"
)

func TestMain(m *testing.M) {
	if os.Getenv("TEST_DATABASE_URL") == "" {
		fmt.Fprintln(os.Stderr, "TEST_DATABASE_URL is not set; run make test-integration")
		os.Exit(2)
	}
	os.Exit(m.Run())
}

type e2e struct {
	t     *testing.T
	dbURL string
	db    store.Config
	addr  string
	st    *store.Store
	stop  context.CancelFunc
	done  chan error
}

func storeConfig(t *testing.T, dbURL string) store.Config {
	t.Helper()
	u, err := url.Parse(dbURL)
	if err != nil {
		t.Fatal(err)
	}
	if p := u.Port(); p != "" && p != "5432" {
		t.Fatalf("the test database listens on port %s, the store connects to 5432", p)
	}
	pw, _ := u.User.Password()
	return store.Config{Host: u.Hostname(), Database: strings.TrimPrefix(u.Path, "/"), User: u.User.Username(), Password: pw}
}

func newE2E(t *testing.T) *e2e {
	t.Helper()
	dbURL := storetest.NewDatabase(t)
	e := &e2e{t: t, dbURL: dbURL, db: storeConfig(t, dbURL), addr: "127.0.0.1:0"}
	e.start()
	t.Cleanup(e.shutdown)
	return e
}

func (e *e2e) start() {
	e.t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, e.db)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := st.Migrate(ctx); err != nil {
		e.t.Fatal(err)
	}
	ln, err := net.Listen("tcp", e.addr)
	if err != nil {
		e.t.Fatal(err)
	}
	e.addr = ln.Addr().String()
	runCtx, stop := context.WithCancel(ctx)
	e.st, e.stop, e.done = st, stop, make(chan error, 1)
	srv := New(testConfig, st, quietLog())
	go func() { e.done <- srv.Run(runCtx, ln) }()
}

func (e *e2e) shutdown() {
	if e.stop == nil {
		return
	}
	e.stop()
	if err := <-e.done; err != nil {
		e.t.Errorf("server stopped with %v", err)
	}
	e.st.Close()
	e.stop = nil
}

func (e *e2e) restart() {
	e.t.Helper()
	e.shutdown()
	e.start()
}

func (e *e2e) do(method, path, body string, c *http.Cookie) (int, []byte) {
	e.t.Helper()
	req, err := http.NewRequest(method, "http://"+e.addr+path, strings.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	if method != http.MethodGet {
		req.Header.Set("Origin", testOrigin)
		req.Header.Set("Content-Type", "application/json")
	}
	if c != nil {
		req.AddCookie(c)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func (e *e2e) must(want int, method, path, body string, c *http.Cookie, v any) {
	e.t.Helper()
	status, b := e.do(method, path, body, c)
	if status != want {
		e.t.Fatalf("%s %s: status %d, want %d; body %s", method, path, status, want, b)
	}
	if v != nil {
		if err := json.Unmarshal(b, v); err != nil {
			e.t.Fatal(err)
		}
	}
}

func (e *e2e) user(login string, admin bool) *http.Cookie {
	e.t.Helper()
	hash, err := HashPassword(testPassword)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.st.CreateUser(context.Background(), login, hash, admin); err != nil {
		e.t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]string{"login": login, "password": testPassword})
	req, _ := http.NewRequest(http.MethodPost, "http://"+e.addr+"/api/login", bytes.NewReader(body))
	req.Header.Set("Origin", testOrigin)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	resp.Body.Close()
	for _, c := range resp.Cookies() {
		if c.Name == sessionCookie && c.Value != "" {
			return &http.Cookie{Name: c.Name, Value: c.Value}
		}
	}
	e.t.Fatalf("login %s: status %d without a session", login, resp.StatusCode)
	return nil
}

type world struct {
	*e2e
	admin, alice, bob *http.Cookie
	page              int64
}

func newWorld(t *testing.T, aliceAccess, bobAccess string) *world {
	t.Helper()
	w := &world{e2e: newE2E(t)}
	w.admin = w.user("root", true)
	w.alice = w.user("alice", false)
	w.bob = w.user("bob", false)
	var p struct{ ID int64 }
	w.must(201, "POST", "/api/pages", `{"title":"Shopping"}`, w.admin, &p)
	w.page = p.ID
	for _, g := range []struct {
		c      *http.Cookie
		login  string
		access string
	}{{w.alice, "alice", aliceAccess}, {w.bob, "bob", bobAccess}} {
		u, err := w.st.UserByLogin(context.Background(), g.login)
		if err != nil {
			t.Fatal(err)
		}
		w.must(204, "PUT", fmt.Sprintf("/api/pages/%d/grants/%d", w.page, u.ID), fmt.Sprintf(`{"access":%q}`, g.access), w.admin, nil)
	}
	return w
}

func (w *world) stored() []byte {
	w.t.Helper()
	snap, err := w.st.LoadPage(context.Background(), w.page)
	if err != nil {
		w.t.Fatal(err)
	}
	p, err := hub.LoadPage(snap, hub.Limits{})
	if err != nil {
		w.t.Fatal(err)
	}
	return p.ValueBytes()
}

type device struct {
	w      *world
	cookie *http.Cookie
	hc     *hub.Client
	c      *wsClient
}

func (w *world) device(c *http.Cookie) *device {
	w.t.Helper()
	var d struct{ Replica uint32 }
	w.must(201, "POST", "/api/devices", "", c, &d)
	return &device{w: w, cookie: c, hc: hub.NewClient(clock.ReplicaID(d.Replica))}
}

func (d *device) online() int {
	d.w.t.Helper()
	c, status := dialPage(d.w.t, "http://"+d.w.addr, d.cookie, strconv.FormatInt(d.w.page, 10))
	if c == nil {
		return status
	}
	d.c = c
	msgs := d.hc.Connect()
	d.c.send(msgs[0])
	if m := d.c.next(); m.Kind() != hub.UpdateMsg {
		d.w.t.Fatalf("hello answered with %s %+v", m.Kind(), m)
	} else if _, err := d.hc.Receive(m); err != nil {
		d.w.t.Fatal(err)
	}
	for _, m := range msgs[1:] {
		d.c.send(m)
	}
	return status
}

func (d *device) mustOnline() {
	d.w.t.Helper()
	if status := d.online(); status != http.StatusSwitchingProtocols {
		d.w.t.Fatalf("upgrade refused with %d", status)
	}
}

func (d *device) offline() {
	_ = d.c.ws.CloseNow()
	d.c = nil
}

func (d *device) edit(f func(hc *hub.Client) (hub.Push, error)) {
	d.w.t.Helper()
	p, err := f(d.hc)
	if err != nil {
		d.w.t.Fatal(err)
	}
	if d.c != nil {
		d.c.send(p)
	}
}

func add(name string) func(hc *hub.Client) (hub.Push, error) {
	return func(hc *hub.Client) (hub.Push, error) { return hc.AddRecord(0, []byte(name)) }
}

func settle(t *testing.T, cond func() bool, ds ...*device) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("the devices did not settle")
		}
		for _, d := range ds {
			if d.c == nil {
				continue
			}
			m, err := d.c.wait(10 * time.Millisecond)
			if err != nil {
				t.Fatalf("connection ended: %v", err)
			}
			if m == nil {
				continue
			}
			out, err := d.hc.Receive(m)
			if err != nil {
				t.Fatalf("receive %s: %v", m.Kind(), err)
			}
			for _, o := range out {
				d.c.send(o)
			}
		}
	}
}

func (w *world) converged(ds ...*device) func() bool {
	return func() bool {
		for _, d := range ds {
			if d.hc.PendingCount() != 0 || !bytes.Equal(d.hc.ValueBytes(), ds[0].hc.ValueBytes()) {
				return false
			}
		}
		return bytes.Equal(ds[0].hc.ValueBytes(), w.stored())
	}
}

func TestE2EConvergence(t *testing.T) {
	w := newWorld(t, accessEdit, accessEdit)
	a, b := w.device(w.alice), w.device(w.bob)
	a.mustOnline()
	b.mustOnline()
	a.edit(add("milk"))
	b.edit(add("bread"))
	settle(t, w.converged(a, b), a, b)

	b.offline()
	a.edit(add("eggs"))
	a.edit(func(hc *hub.Client) (hub.Push, error) { return hc.EditField(hc.Records()[0], "qty", []byte("2")) })
	b.edit(add("butter"))
	b.edit(func(hc *hub.Client) (hub.Push, error) { return hc.MoveRecord(0, 2) })
	settle(t, func() bool { return a.hc.PendingCount() == 0 }, a)
	b.mustOnline()
	settle(t, w.converged(a, b), a, b)
	if n := len(a.hc.Records()); n != 4 {
		t.Fatalf("%d records, want 4", n)
	}
}

func TestE2EAckSurvivesRestart(t *testing.T) {
	w := newWorld(t, accessEdit, accessRead)
	a := w.device(w.alice)
	a.mustOnline()
	a.edit(add("milk"))
	settle(t, func() bool { return a.hc.PendingCount() == 0 }, a)

	w.restart()
	a.c.closed(0, websocket.StatusGoingAway)
	a.c = nil

	fresh := w.device(w.bob)
	fresh.mustOnline()
	a.mustOnline()
	settle(t, w.converged(a, fresh), a, fresh)
	if recs := fresh.hc.Records(); len(recs) != 1 {
		t.Fatalf("a new device sees %d records after the restart, want 1", len(recs))
	}
}

func TestE2ELostDatabase(t *testing.T) {
	w := newWorld(t, accessEdit, accessEdit)
	a, b := w.device(w.alice), w.device(w.bob)
	a.mustOnline()
	b.mustOnline()
	a.edit(add("milk"))
	settle(t, w.converged(a, b), a, b)

	storetest.SetConnectable(t, w.dbURL, false)
	a.edit(add("bread"))
	a.c.closed(hub.Internal, websocket.StatusInternalError)
	b.c.closed(hub.Internal, websocket.StatusInternalError)
	a.c, b.c = nil, nil
	if a.hc.PendingCount() != 1 {
		t.Fatalf("%d pending pushes, want 1", a.hc.PendingCount())
	}
	if status := a.online(); status != http.StatusInternalServerError {
		t.Fatalf("upgrade without the database: %d, want 500", status)
	}

	storetest.SetConnectable(t, w.dbURL, true)
	snap, err := w.st.LoadPage(context.Background(), w.page)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Seq != 1 {
		t.Fatalf("stored seq %d after the lost commit, want 1", snap.Seq)
	}
	a.mustOnline()
	b.mustOnline()
	settle(t, w.converged(a, b), a, b)
	if snap, err = w.st.LoadPage(context.Background(), w.page); err != nil || snap.Seq != 2 {
		t.Fatalf("stored seq %d (%v) after the retry, want 2", snap.Seq, err)
	}
}

func TestE2EReadPushForbidden(t *testing.T) {
	w := newWorld(t, accessEdit, accessRead)
	a, b := w.device(w.alice), w.device(w.bob)
	a.mustOnline()
	a.edit(add("milk"))
	settle(t, func() bool { return a.hc.PendingCount() == 0 }, a)
	b.mustOnline()
	settle(t, func() bool { return bytes.Equal(a.hc.ValueBytes(), b.hc.ValueBytes()) }, b)

	b.edit(add("bread"))
	b.c.closed(hub.Forbidden, websocket.StatusPolicyViolation)
	if !bytes.Equal(w.stored(), a.hc.ValueBytes()) {
		t.Fatal("the push of a read device changed the page")
	}
}

func TestE2ERevokedGrant(t *testing.T) {
	w := newWorld(t, accessEdit, accessEdit)
	b := w.device(w.bob)
	b.mustOnline()
	u, err := w.st.UserByLogin(context.Background(), "bob")
	if err != nil {
		t.Fatal(err)
	}
	w.must(204, "DELETE", fmt.Sprintf("/api/pages/%d/grants/%d", w.page, u.ID), "", w.admin, nil)
	b.c.closed(hub.Forbidden, websocket.StatusPolicyViolation)
	if status := b.online(); status != http.StatusForbidden {
		t.Fatalf("upgrade after the revoke: %d, want 403", status)
	}
}
