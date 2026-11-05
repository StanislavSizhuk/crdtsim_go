package repl_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/repl/adapter"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

func newGCounter(t *testing.T, id clock.ReplicaID) repl.Replica {
	t.Helper()
	r, err := repl.New(crdt.KindGCounter, repl.ModeState, id, repl.Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

func inc(t *testing.T, r repl.Replica, id uint64) repl.Effect {
	t.Helper()
	e, err := r.Local(workload.Op{ID: id, Replica: r.ID(), Kind: workload.OpInc, N: 1})
	if err != nil {
		t.Fatalf("Local: %v", err)
	}
	return e
}

// sendAll delivers every envelope of a timer round of from to the replicas
// it addresses.
func sendAll(t *testing.T, from repl.Replica, byID map[clock.ReplicaID]repl.Replica) {
	t.Helper()
	peers := []clock.ReplicaID{}
	for id := range byID {
		if id != from.ID() {
			peers = append(peers, id)
		}
	}
	for _, env := range from.OnTimer(0, peers) {
		replies, err := byID[env.To].Receive(0, from.ID(), env.Payload)
		if err != nil {
			t.Fatalf("Receive: %v", err)
		}
		if len(replies) != 0 {
			t.Fatalf("state protocol replied with %d envelopes", len(replies))
		}
	}
}

func TestNewRejectsUnsupported(t *testing.T) {
	tests := []struct {
		name string
		kind crdt.Kind
		mode repl.Mode
	}{
		{"baseline delta", crdt.KindBaselineLWW, repl.ModeDelta},
		{"unknown mode", crdt.KindGCounter, repl.ModeOp + 1},
		{"baseline op", crdt.KindBaselineLWW, repl.ModeOp},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := repl.New(tt.kind, tt.mode, 1, repl.Config{}); !errors.Is(err, repl.ErrUnsupported) {
				t.Errorf("New = %v, want ErrUnsupported", err)
			}
		})
	}
	if _, err := repl.NewOracle(crdt.KindBaselineLWW, repl.ModeOp, repl.Config{}); !errors.Is(err, repl.ErrUnsupported) {
		t.Errorf("NewOracle(baseline, op) = %v, want ErrUnsupported", err)
	}
	// The baseline runs in state mode only, and needs its granularity
	// (tech.md §9).
	for _, g := range []string{"", "page"} {
		if _, err := repl.New(crdt.KindBaselineLWW, repl.ModeState, 1, repl.Config{BaselineGranularity: g}); err == nil {
			t.Errorf("baseline with granularity %q accepted", g)
		}
		if _, err := repl.NewOracle(crdt.KindBaselineLWW, repl.ModeState, repl.Config{BaselineGranularity: g}); err == nil {
			t.Errorf("baseline oracle with granularity %q accepted", g)
		}
	}
	if _, err := repl.New(crdt.KindGCounter, repl.ModeState, 0, repl.Config{}); err == nil {
		t.Error("New accepted ID 0, which is reserved for the relay")
	}
	if r := newGCounter(t, 3); r.ID() != 3 {
		t.Errorf("ID() = %d, want 3", r.ID())
	}
}

func TestLocalRejectsWrongKind(t *testing.T) {
	r := newGCounter(t, 1)
	_, err := r.Local(workload.Op{ID: 1, Replica: 1, Kind: workload.OpAdd})
	if !errors.Is(err, adapter.ErrWrongKind) {
		t.Fatalf("Local(OpAdd) = %v, want ErrWrongKind", err)
	}
	if _, err := r.Local(workload.Op{ID: 2, Replica: 1, Kind: workload.OpInc, N: -1}); err == nil {
		t.Fatal("Local accepted a negative increment")
	}
}

// Replicas that exchange full states converge to the oracle that absorbed
// every local effect (6.3, 6.5).
func TestStateReplicasConvergeToOracle(t *testing.T) {
	oracle, err := repl.NewOracle(crdt.KindGCounter, repl.ModeState, repl.Config{})
	if err != nil {
		t.Fatal(err)
	}
	byID := map[clock.ReplicaID]repl.Replica{}
	for id := clock.ReplicaID(1); id <= 3; id++ {
		byID[id] = newGCounter(t, id)
	}
	var opID uint64
	for id := clock.ReplicaID(1); id <= 3; id++ {
		for range int(id) {
			opID++
			if err := oracle.Absorb(inc(t, byID[id], opID)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for id := clock.ReplicaID(1); id <= 3; id++ {
		sendAll(t, byID[id], byID)
	}
	want := oracle.ValueBytes()
	var w codec.Writer
	w.Uvarint(6)
	if !bytes.Equal(want, w.Data()) {
		t.Fatalf("oracle value %x, want uvarint 6", want)
	}
	for id, r := range byID {
		if got := r.ValueBytes(); !bytes.Equal(got, want) {
			t.Errorf("replica %d value %x, oracle %x", id, got, want)
		}
	}
}

// PN-Counter replicas that exchange full states converge to the oracle,
// whose value is the number of increments minus decrements (6.3, 6.5).
func TestPNCounterReplicasConvergeToOracle(t *testing.T) {
	oracle, err := repl.NewOracle(crdt.KindPNCounter, repl.ModeState, repl.Config{})
	if err != nil {
		t.Fatal(err)
	}
	byID := map[clock.ReplicaID]repl.Replica{}
	for id := clock.ReplicaID(1); id <= 3; id++ {
		if byID[id], err = repl.New(crdt.KindPNCounter, repl.ModeState, id, repl.Config{}); err != nil {
			t.Fatal(err)
		}
	}
	ops := []struct {
		replica clock.ReplicaID
		kind    workload.OpKind
		count   int
	}{{1, workload.OpInc, 2}, {2, workload.OpDec, 3}, {3, workload.OpInc, 4}, {1, workload.OpDec, 1}}
	var opID uint64
	for _, o := range ops {
		for range o.count {
			opID++
			e, err := byID[o.replica].Local(workload.Op{ID: opID, Replica: o.replica, Kind: o.kind, N: 1})
			if err != nil {
				t.Fatal(err)
			}
			if err := oracle.Absorb(e); err != nil {
				t.Fatal(err)
			}
		}
	}
	for id := clock.ReplicaID(1); id <= 3; id++ {
		sendAll(t, byID[id], byID)
	}
	var w codec.Writer
	w.Varint(2)
	if got := oracle.ValueBytes(); !bytes.Equal(got, w.Data()) {
		t.Fatalf("oracle value %x, want varint 2", got)
	}
	for id, r := range byID {
		if got := r.ValueBytes(); !bytes.Equal(got, oracle.ValueBytes()) {
			t.Errorf("replica %d value %x, oracle %x", id, got, oracle.ValueBytes())
		}
	}
}

// The state replica moves its clock past every merged timestamp (tech.md
// §5.1), so an LWW write made after receiving another one wins over it,
// even from a smaller replica ID, and the oracle agrees (6.5).
func TestLWWWriteAfterMergeWins(t *testing.T) {
	oracle, err := repl.NewOracle(crdt.KindLWWRegister, repl.ModeState, repl.Config{})
	if err != nil {
		t.Fatal(err)
	}
	byID := map[clock.ReplicaID]repl.Replica{}
	for id := clock.ReplicaID(1); id <= 2; id++ {
		if byID[id], err = repl.New(crdt.KindLWWRegister, repl.ModeState, id, repl.Config{}); err != nil {
			t.Fatal(err)
		}
	}
	set := func(id clock.ReplicaID, opID uint64, v string) {
		t.Helper()
		e, err := byID[id].Local(workload.Op{ID: opID, Replica: id, Kind: workload.OpSet, Value: []byte(v)})
		if err != nil {
			t.Fatal(err)
		}
		if err := oracle.Absorb(e); err != nil {
			t.Fatal(err)
		}
	}
	for i := range uint64(3) {
		set(2, i+1, "early")
	}
	sendAll(t, byID[2], byID)
	set(1, 4, "late")
	sendAll(t, byID[1], byID)
	want := []byte{1, 4, 'l', 'a', 't', 'e'}
	if got := oracle.ValueBytes(); !bytes.Equal(got, want) {
		t.Fatalf("oracle value %x, want %x", got, want)
	}
	for id, r := range byID {
		if got := r.ValueBytes(); !bytes.Equal(got, want) {
			t.Errorf("replica %d value %x, want %x", id, got, want)
		}
	}
}

// OR-Set replicas converge to the oracle with add-wins semantics: a remove
// on one replica does not cancel an add it has not seen (5.4, 6.5). A remove
// from an empty view is skipped as ErrNoop.
func TestORSetReplicasConvergeAddWins(t *testing.T) {
	oracle, err := repl.NewOracle(crdt.KindORSet, repl.ModeState, repl.Config{})
	if err != nil {
		t.Fatal(err)
	}
	byID := map[clock.ReplicaID]repl.Replica{}
	for id := clock.ReplicaID(1); id <= 2; id++ {
		if byID[id], err = repl.New(crdt.KindORSet, repl.ModeState, id, repl.Config{}); err != nil {
			t.Fatal(err)
		}
	}
	var opID uint64
	local := func(id clock.ReplicaID, kind workload.OpKind, elem string) error {
		t.Helper()
		opID++
		e, err := byID[id].Local(workload.Op{ID: opID, Replica: id, Kind: kind, Elem: elem})
		if err == nil {
			err = oracle.Absorb(e)
		}
		return err
	}
	if err := local(2, workload.OpRemove, ""); !errors.Is(err, repl.ErrNoop) {
		t.Fatalf("remove from an empty set = %v, want ErrNoop", err)
	}
	for _, step := range []struct {
		id   clock.ReplicaID
		kind workload.OpKind
		elem string
	}{{1, workload.OpAdd, "x"}, {1, workload.OpAdd, "y"}} {
		if err := local(step.id, step.kind, step.elem); err != nil {
			t.Fatal(err)
		}
	}
	sendAll(t, byID[1], byID)
	if err := local(1, workload.OpAdd, "x"); err != nil { // concurrent with ...
		t.Fatal(err)
	}
	if err := local(2, workload.OpRemove, ""); err != nil { // ... the remove of x, the first element
		t.Fatal(err)
	}
	sendAll(t, byID[1], byID)
	sendAll(t, byID[2], byID)
	var w codec.Writer
	w.Count(2)
	w.Text("x")
	w.Text("y")
	if got := oracle.ValueBytes(); !bytes.Equal(got, w.Data()) {
		t.Fatalf("oracle value %x, want {x, y} %x", got, w.Data())
	}
	for id, r := range byID {
		if got := r.ValueBytes(); !bytes.Equal(got, w.Data()) {
			t.Errorf("replica %d value %x, want %x", id, got, w.Data())
		}
		if st := r.Stats(); st.Tombstones != 1 || st.Live != 2 {
			t.Errorf("replica %d Stats() = %+v, want 1 tombstone and 2 elements", id, st)
		}
	}
}

// OR-Map replicas converge to the oracle (5.4, 6.5): a put concurrent with
// a delete of the key survives it, and of two concurrent puts the larger
// Lamport timestamp wins, here by replica ID at equal time. A delete from an
// empty view is skipped as ErrNoop.
func TestORMapReplicasConverge(t *testing.T) {
	oracle, err := repl.NewOracle(crdt.KindORMap, repl.ModeState, repl.Config{})
	if err != nil {
		t.Fatal(err)
	}
	byID := map[clock.ReplicaID]repl.Replica{}
	for id := clock.ReplicaID(1); id <= 2; id++ {
		if byID[id], err = repl.New(crdt.KindORMap, repl.ModeState, id, repl.Config{}); err != nil {
			t.Fatal(err)
		}
	}
	var opID uint64
	local := func(id clock.ReplicaID, kind workload.OpKind, key, v string) error {
		t.Helper()
		opID++
		e, err := byID[id].Local(workload.Op{ID: opID, Replica: id, Kind: kind, Elem: key, Value: []byte(v)})
		if err == nil {
			err = oracle.Absorb(e)
		}
		return err
	}
	if err := local(2, workload.OpDelete, "", ""); !errors.Is(err, repl.ErrNoop) {
		t.Fatalf("delete from an empty map = %v, want ErrNoop", err)
	}
	if err := local(1, workload.OpPut, "k", "v1"); err != nil {
		t.Fatal(err)
	}
	sendAll(t, byID[1], byID)
	for _, step := range []struct {
		id     clock.ReplicaID
		kind   workload.OpKind
		key, v string
	}{
		{1, workload.OpPut, "k", "v2"}, // concurrent with ...
		{2, workload.OpDelete, "", ""}, // ... the delete of k, the only key
		{1, workload.OpPut, "j", "y"},  // time 3 at replica 1 ...
		{2, workload.OpPut, "j", "x"},  // ... and at replica 2, which wins
	} {
		if err := local(step.id, step.kind, step.key, step.v); err != nil {
			t.Fatal(err)
		}
	}
	sendAll(t, byID[1], byID)
	sendAll(t, byID[2], byID)
	var w codec.Writer
	w.Count(2)
	w.Text("j")
	w.Bytes([]byte("x"))
	w.Text("k")
	w.Bytes([]byte("v2"))
	if got := oracle.ValueBytes(); !bytes.Equal(got, w.Data()) {
		t.Fatalf("oracle value %x, want {j: x, k: v2} %x", got, w.Data())
	}
	for id, r := range byID {
		if got := r.ValueBytes(); !bytes.Equal(got, w.Data()) {
			t.Errorf("replica %d value %x, want %x", id, got, w.Data())
		}
		if st := r.Stats(); st.Tombstones != 1 || st.Live != 2 {
			t.Errorf("replica %d Stats() = %+v, want 1 tombstone and 2 keys", id, st)
		}
	}
}

// The 5.4 Lamport rule through replicas: the state replica observes every
// merged node ID, so an insert made after a merge lands where it was asked,
// in front of the merged node that follows its origin; concurrent inserts
// at one place come out in the same order everywhere and match the oracle.
func TestRGAInsertAfterMergeLandsWhereAsked(t *testing.T) {
	oracle, err := repl.NewOracle(crdt.KindRGA, repl.ModeState, repl.Config{})
	if err != nil {
		t.Fatal(err)
	}
	byID := map[clock.ReplicaID]repl.Replica{}
	for id := clock.ReplicaID(1); id <= 2; id++ {
		if byID[id], err = repl.New(crdt.KindRGA, repl.ModeState, id, repl.Config{}); err != nil {
			t.Fatal(err)
		}
	}
	var opID uint64
	local := func(id clock.ReplicaID, kind workload.OpKind, v string, pos float64) error {
		t.Helper()
		opID++
		e, err := byID[id].Local(workload.Op{ID: opID, Replica: id, Kind: kind, Value: []byte(v), Pos: pos})
		if err == nil {
			err = oracle.Absorb(e)
		}
		return err
	}
	list := func(vs ...string) []byte {
		var w codec.Writer
		w.Count(len(vs))
		for _, v := range vs {
			w.Bytes([]byte(v))
		}
		return w.Data()
	}
	if err := local(2, workload.OpDeleteAt, "", 0); !errors.Is(err, repl.ErrNoop) {
		t.Fatalf("delete from an empty list = %v, want ErrNoop", err)
	}
	if err := local(1, workload.OpInsert, "a", 0); err != nil {
		t.Fatal(err)
	}
	sendAll(t, byID[1], byID)
	if err := local(2, workload.OpInsert, "b", 0.9); err != nil { // after a
		t.Fatal(err)
	}
	sendAll(t, byID[2], byID)
	if err := local(1, workload.OpInsert, "c", 0.5); err != nil { // between a and b
		t.Fatal(err)
	}
	if got := byID[1].ValueBytes(); !bytes.Equal(got, list("a", "c", "b")) {
		t.Fatalf("replica 1 list %x, want [a c b]: the insert after the merge jumped", got)
	}
	if err := local(2, workload.OpInsert, "d", 0.5); err != nil { // between a and b, concurrently
		t.Fatal(err)
	}
	sendAll(t, byID[1], byID)
	sendAll(t, byID[2], byID)
	want := list("a", "d", "c", "b")
	if got := oracle.ValueBytes(); !bytes.Equal(got, want) {
		t.Fatalf("oracle list %x, want [a d c b] %x", got, want)
	}
	for id, r := range byID {
		if got := r.ValueBytes(); !bytes.Equal(got, want) {
			t.Errorf("replica %d list %x, want %x", id, got, want)
		}
	}
}

// ListDoc replicas converge to the oracle (5.4, 6.5): a record deleted on
// one replica while another edits it is invisible with all its fields, and
// two concurrent moves of one record leave two copies of it.
func TestListDocReplicasConverge(t *testing.T) {
	oracle, err := repl.NewOracle(crdt.KindListDoc, repl.ModeState, repl.Config{})
	if err != nil {
		t.Fatal(err)
	}
	byID := map[clock.ReplicaID]repl.Replica{}
	for id := clock.ReplicaID(1); id <= 2; id++ {
		if byID[id], err = repl.New(crdt.KindListDoc, repl.ModeState, id, repl.Config{}); err != nil {
			t.Fatal(err)
		}
	}
	var opID uint64
	local := func(id clock.ReplicaID, op workload.Op) error {
		t.Helper()
		opID++
		op.ID, op.Replica = opID, id
		e, err := byID[id].Local(op)
		if err == nil {
			err = oracle.Absorb(e)
		}
		return err
	}
	if err := local(2, workload.Op{Kind: workload.OpMoveRecord}); !errors.Is(err, repl.ErrNoop) {
		t.Fatalf("move in an empty list = %v, want ErrNoop", err)
	}
	for _, v := range []string{"milk", "tea"} { // r1.1, r1.2
		if err := local(1, workload.Op{Kind: workload.OpAddRecord, Value: []byte(v), Pos: 0.99}); err != nil {
			t.Fatal(err)
		}
	}
	sendAll(t, byID[1], byID)
	for _, step := range []struct {
		id clock.ReplicaID
		op workload.Op
	}{
		{1, workload.Op{Kind: workload.OpDeleteRecord, Pos: 0}},                                   // milk, while ...
		{2, workload.Op{Kind: workload.OpEditField, Field: "qty", Value: []byte("2"), Pos: 0}},    // ... 2 edits it
		{1, workload.Op{Kind: workload.OpMoveRecord, Pos: 0, To: 0}},                              // tea, now first ...
		{2, workload.Op{Kind: workload.OpMoveRecord, Pos: 0.9, To: 0}},                            // ... and moved to first by 2
		{2, workload.Op{Kind: workload.OpEditField, Field: "note", Value: []byte("x"), Pos: 0.9}}, // milk, second at 2 now
	} {
		if err := local(step.id, step.op); err != nil {
			t.Fatal(err)
		}
	}
	sendAll(t, byID[1], byID)
	sendAll(t, byID[2], byID)
	var w codec.Writer
	w.Count(2)
	for range 2 {
		w.Text("r1.2")
		w.Count(1)
		w.Text("name")
		w.Bytes([]byte("tea"))
	}
	if got := oracle.ValueBytes(); !bytes.Equal(got, w.Data()) {
		t.Fatalf("oracle value %x, want tea twice and no milk %x", got, w.Data())
	}
	for id, r := range byID {
		if got := r.ValueBytes(); !bytes.Equal(got, w.Data()) {
			t.Errorf("replica %d value %x, want %x", id, got, w.Data())
		}
		if st := r.Stats(); st.Live != 1 {
			t.Errorf("replica %d Stats() = %+v, want 1 distinct record", id, st)
		}
	}
}

// Baseline replicas run in state mode and converge to the oracle (tech.md
// §9), yet lose updates: with replica 2's clock 1 s behind, its edit of the
// record replica 1 added, made after it received the record, is lost in
// both granularities.
func TestBaselineReplicasConvergeAndLose(t *testing.T) {
	for _, g := range []string{"document", "record"} {
		t.Run(g, func(t *testing.T) {
			cfg := repl.Config{BaselineGranularity: g}
			oracle, err := repl.NewOracle(crdt.KindBaselineLWW, repl.ModeState, cfg)
			if err != nil {
				t.Fatal(err)
			}
			byID := map[clock.ReplicaID]repl.Replica{}
			for id, skew := range map[clock.ReplicaID]int64{1: 0, 2: -1_000} {
				c := cfg
				c.ClockSkewMs = skew
				if byID[id], err = repl.New(crdt.KindBaselineLWW, repl.ModeState, id, c); err != nil {
					t.Fatal(err)
				}
			}
			local := func(id clock.ReplicaID, op workload.Op) {
				t.Helper()
				op.Replica = id
				e, err := byID[id].Local(op)
				if err != nil {
					t.Fatal(err)
				}
				if err := oracle.Absorb(e); err != nil {
					t.Fatal(err)
				}
			}
			local(1, workload.Op{ID: 1, At: 100, Kind: workload.OpAddRecord, Value: []byte("milk")})
			sendAll(t, byID[1], byID)
			local(2, workload.Op{ID: 2, At: 500, Kind: workload.OpEditField, Field: "qty", Value: []byte("2")})
			local(1, workload.Op{ID: 3, At: 600, Kind: workload.OpAddRecord, Value: []byte("tea"), Pos: 0.99})
			sendAll(t, byID[1], byID)
			sendAll(t, byID[2], byID)
			want := []string{"milk", "tea"}
			var w codec.Writer
			w.Count(len(want))
			for i, name := range want {
				w.Text(fmt.Sprintf("r1.%d", i+1))
				w.Count(1)
				w.Text("name")
				w.Bytes([]byte(name))
			}
			if got := oracle.ValueBytes(); !bytes.Equal(got, w.Data()) {
				t.Fatalf("oracle value %x, want %q without the edit %x", got, want, w.Data())
			}
			for id, r := range byID {
				if got := r.ValueBytes(); !bytes.Equal(got, w.Data()) {
					t.Errorf("replica %d value %x, want %x", id, got, w.Data())
				}
			}
		})
	}
	if _, err := repl.New(crdt.KindBaselineLWW, repl.ModeDelta, 1, repl.Config{BaselineGranularity: "record"}); !errors.Is(err, repl.ErrUnsupported) {
		t.Errorf("baseline in delta mode = %v, want ErrUnsupported", err)
	}
}

func TestOnTimerSendsStateMsgToEveryPeer(t *testing.T) {
	r := newGCounter(t, 1)
	inc(t, r, 1)
	if envs := r.OnTimer(0, nil); len(envs) != 0 {
		t.Fatalf("OnTimer without peers sent %d messages", len(envs))
	}
	envs := r.OnTimer(0, []clock.ReplicaID{2, 5})
	if len(envs) != 2 || envs[0].To != 2 || envs[1].To != 5 {
		t.Fatalf("OnTimer envelopes = %+v, want one to 2 and one to 5", envs)
	}
	for _, e := range envs {
		if repl.MsgKind(e.Payload[0]) != repl.StateMsg {
			t.Errorf("payload kind %d, want StateMsg", e.Payload[0])
		}
	}
}

// T12: receiving the same message again does not change the state.
func TestT12DuplicateStateMsgIsIdempotent(t *testing.T) {
	a, b := newGCounter(t, 1), newGCounter(t, 2)
	inc(t, a, 1)
	inc(t, b, 2)
	msg := a.OnTimer(0, []clock.ReplicaID{2})[0].Payload
	if _, err := b.Receive(0, 1, msg); err != nil {
		t.Fatal(err)
	}
	once := b.OnTimer(0, []clock.ReplicaID{1})[0].Payload
	for range 3 {
		if _, err := b.Receive(0, 1, msg); err != nil {
			t.Fatal(err)
		}
	}
	if twice := b.OnTimer(0, []clock.ReplicaID{1})[0].Payload; !bytes.Equal(once, twice) {
		t.Fatal("a duplicate StateMsg changed the state")
	}
}

func TestStatsAreStateSizes(t *testing.T) {
	r := newGCounter(t, 1)
	inc(t, r, 1)
	st := r.Stats()
	if st.BufferBytes != 0 || st.ClockBytes != 0 || st.Live != 1 || st.StateBytes == 0 {
		t.Fatalf("Stats() = %+v", st)
	}
}

func TestReceiveRejectsCorruptPayload(t *testing.T) {
	good := newGCounter(t, 2).OnTimer(0, []clock.ReplicaID{1})[0].Payload
	for _, p := range [][]byte{
		nil,
		{byte(repl.DeltaMsg), 0},
		{byte(repl.StateMsg)},
		{byte(repl.StateMsg), 5, 1},
		{byte(repl.StateMsg), 5, 1, 1, 1, 1, 0}, // state with a zero entry
		append(append([]byte{}, good...), 0),
	} {
		r := newGCounter(t, 1)
		inc(t, r, 1)
		before := r.ValueBytes()
		if _, err := r.Receive(0, 2, p); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("Receive(%x) = %v, want ErrCorrupt", p, err)
		}
		if !bytes.Equal(r.ValueBytes(), before) {
			t.Errorf("rejected payload %x changed the value", p)
		}
	}
}

func TestOracleRejectsCorruptEffect(t *testing.T) {
	o, err := repl.NewOracle(crdt.KindGCounter, repl.ModeDelta, repl.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Absorb(repl.Effect{9}); !errors.Is(err, codec.ErrCorrupt) {
		t.Fatalf("Absorb = %v, want ErrCorrupt", err)
	}
}

func TestMsgKindNames(t *testing.T) {
	want := map[repl.MsgKind]string{
		repl.StateMsg: "state", repl.DeltaMsg: "delta", repl.AckMsg: "ack",
		repl.OpsMsg: "ops", repl.DigestMsg: "digest", 0: "msg0",
	}
	for k, name := range want {
		if k.String() != name {
			t.Errorf("MsgKind(%d).String() = %q, want %q", k, k.String(), name)
		}
	}
}

// Any payload is an error or a valid message, never a panic.
func FuzzReceive(f *testing.F) {
	f.Add([]byte{byte(repl.StateMsg), 3, 1, 1, 0})
	f.Fuzz(func(t *testing.T, payload []byte) {
		r, err := repl.New(crdt.KindGCounter, repl.ModeState, 1, repl.Config{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.Receive(0, 2, payload); err != nil && !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
	})
}
