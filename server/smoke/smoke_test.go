//go:build smoke

package smoke

import (
	"bytes"
	"fmt"
	"net/http"
	"slices"
	"testing"

	"github.com/coder/websocket"

	"github.com/StanislavSizhuk/crdtsim/repl/hub"
)

// The phases of make deploy-smoke in their order (tech.md §22.12 v31). Each
// one is a go test run of its own; the Makefile acts between them.

// TestSmokeSync (T30): edits on two devices, one offline and back, and
// both converge; the push of a read device gets forbidden; a revoked grant
// closes the connection. Last, one push is acknowledged right before the
// Makefile restarts the server.
func TestSmokeSync(t *testing.T) {
	s := newStack(t, true)
	s.login(adminLogin, s.adminPassword())
	for _, login := range []string{"alice", "bob", "carol", "dave"} {
		s.createUser(login)
	}
	var p struct {
		ID int64 `json:"id"`
	}
	s.must(http.StatusCreated, http.MethodPost, "/api/pages", adminLogin, map[string]string{"title": "Smoke"}, &p)
	s.st.Page = p.ID
	for _, g := range []struct{ login, access string }{
		{"alice", "edit"}, {"bob", "edit"}, {"carol", "read"}, {"dave", "edit"},
	} {
		s.must(http.StatusNoContent, http.MethodPut, s.grantPath(g.login), adminLogin, map[string]string{"access": g.access}, nil)
	}

	a, b := s.newDevice("a", "alice"), s.newDevice("b", "bob")
	a.mustOnline()
	b.mustOnline()
	a.edit(add("milk"))
	b.edit(add("bread"))
	settle(t, converged(a, b), a, b)

	b.offline()
	a.edit(add("eggs"))
	a.edit(editField(0, "qty", "2"))
	b.edit(add("butter"))
	b.edit(move(0, 2))
	settle(t, acked(a), a)
	b.mustOnline()
	settle(t, converged(a, b), a, b)
	if n := len(a.hc.Records()); n != 4 {
		t.Fatalf("%d records after the offline edits, want 4: %v", n, a)
	}
	fresh := s.newDevice("fresh", "alice")
	fresh.mustOnline()
	settle(t, converged(a, b, fresh), a, b, fresh)

	// The push of a read device gets forbidden and changes nothing.
	c := s.newDevice("c", "carol")
	c.mustOnline()
	settle(t, synced(c), c)
	c.edit(add("not allowed"))
	c.c.closed(hub.Forbidden, websocket.StatusPolicyViolation)
	c.c = nil
	check := s.newDevice("check", "bob")
	check.mustOnline()
	settle(t, converged(a, check), a, check)

	// A revoked grant closes the connection, and the next upgrade is 403.
	d := s.newDevice("d", "dave")
	d.mustOnline()
	settle(t, synced(d), d)
	s.must(http.StatusNoContent, http.MethodDelete, s.grantPath("dave"), adminLogin, nil, nil)
	d.c.closed(hub.Forbidden, websocket.StatusPolicyViolation)
	d.c = nil
	if status := d.online(); status != http.StatusForbidden {
		t.Fatalf("upgrade after the revoke: %d, want 403", status)
	}

	a.edit(add("before restart"))
	settle(t, converged(a, b), a, b)
	s.save(a, b)
}

// TestSmokeRestarted (T30), after the server restarted: the push
// acknowledged last is stored, and both devices reconnect and converge. The
// common value is what the following deploy-backup dumps.
func TestSmokeRestarted(t *testing.T) {
	s := newStack(t, false)
	a, b := s.loadDevice("a"), s.loadDevice("b")
	fresh := s.newDevice("fresh", "bob")
	fresh.mustOnline()
	settle(t, synced(fresh), fresh)
	if !bytes.Equal(fresh.hc.ValueBytes(), a.hc.ValueBytes()) || !slices.Contains(fresh.names(), "before restart") {
		t.Fatalf("after the restart the page is %v, want the acknowledged %v", fresh, a)
	}
	a.mustOnline()
	b.mustOnline()
	settle(t, converged(a, b, fresh), a, b, fresh)
	s.st.BackupValue = a.hc.ValueBytes()
	s.save(a, b)
}

// TestSmokeAfterBackup (T26 before the restore): both devices push edits
// that the server acknowledges after the backup, and one more edit stays
// pending on a device that went offline.
func TestSmokeAfterBackup(t *testing.T) {
	s := newStack(t, false)
	a, b := s.loadDevice("a"), s.loadDevice("b")
	a.mustOnline()
	b.mustOnline()
	settle(t, converged(a, b), a, b)
	if !bytes.Equal(a.hc.ValueBytes(), s.st.BackupValue) {
		t.Fatalf("the page changed after the backup: %v", a)
	}
	a.edit(add("after backup a"))
	a.edit(editField(0, "note", "after backup"))
	b.edit(add("after backup b"))
	settle(t, converged(a, b), a, b)
	b.offline()
	b.edit(add("after backup b offline"))
	a.offline()
	s.st.AfterBackup = []string{"after backup a", "after backup b", "after backup b offline"}
	s.save(a, b)
}

// TestSmokeRestored (T26), after deploy-restore of the backup: the page is
// the backup's with a new epoch; every device reconnects and rebases, and
// every edit after the backup is back.
func TestSmokeRestored(t *testing.T) {
	s := newStack(t, false)
	a, b := s.loadDevice("a"), s.loadDevice("b")
	ha, hb := a.hello(), b.hello()
	fresh := s.newDevice("fresh", "alice")
	fresh.mustOnline()
	settle(t, synced(fresh), fresh)
	hf := fresh.hello()
	if hf.Epoch == ha.Epoch || hf.Epoch == hb.Epoch {
		t.Fatalf("the restored page keeps the epoch %d of the devices", hf.Epoch)
	}
	if !bytes.Equal(fresh.hc.ValueBytes(), s.st.BackupValue) {
		t.Fatalf("the restored page is %v, not the value of the backup", fresh)
	}

	// Move the page to device a's position. With its old epoch, a's Hello
	// would now get an empty Update, and a would never push its edits after
	// the backup again: the case rotate-epochs exists for.
	if ha.After <= hf.After {
		t.Fatalf("device a is at %d, not after the restored position %d", ha.After, hf.After)
	}
	var restored []string
	for i := hf.After; i < ha.After; i++ {
		name := fmt.Sprintf("after restore %d", i)
		restored = append(restored, name)
		fresh.edit(add(name))
	}
	settle(t, acked(fresh), fresh)
	if got := fresh.hello().After; got != ha.After {
		t.Fatalf("the page is at %d, want %d", got, ha.After)
	}

	a.mustOnline()
	b.mustOnline()
	settle(t, converged(a, b, fresh), a, b, fresh)
	check := s.newDevice("check", "bob")
	check.mustOnline()
	settle(t, converged(a, b, fresh, check), a, b, fresh, check)
	have := check.names()
	for _, name := range append(slices.Clone(s.st.AfterBackup), restored...) {
		if !slices.Contains(have, name) {
			t.Errorf("record %q is missing after the restore: %v", name, check)
		}
	}
}
