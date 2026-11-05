package repl_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// equivKinds are the CRDT kinds with the op kinds their traces hold.
var equivKinds = []struct {
	name string
	kind crdt.Kind
	ops  []workload.OpKind
}{
	{"gcounter", crdt.KindGCounter, []workload.OpKind{workload.OpInc}},
	{"pncounter", crdt.KindPNCounter, []workload.OpKind{workload.OpInc, workload.OpDec}},
	{"lwwreg", crdt.KindLWWRegister, []workload.OpKind{workload.OpSet}},
	{"orset", crdt.KindORSet, []workload.OpKind{workload.OpAdd, workload.OpRemove}},
	{"ormap", crdt.KindORMap, []workload.OpKind{workload.OpPut, workload.OpDelete}},
	{"rga", crdt.KindRGA, []workload.OpKind{workload.OpInsert, workload.OpDeleteAt, workload.OpMove}},
	{"listdoc", crdt.KindListDoc, []workload.OpKind{workload.OpAddRecord, workload.OpDeleteRecord, workload.OpEditField, workload.OpMoveRecord}},
}

var modes = []repl.Mode{repl.ModeState, repl.ModeDelta, repl.ModeOp}

// mergeInto makes to hold everything from holds, and from learn nothing of
// to: one message stream from from to to, without loss. In state mode it
// is the full state; in delta mode the delta interval or full state, whose
// ack goes back; in op mode the push of the ops from has not sent to, its
// digest withheld so that to does not answer with its own ops.
func mergeInto(t *rapid.T, mode repl.Mode, from, to repl.Replica) {
	for _, env := range from.OnTimer(0, []clock.ReplicaID{to.ID()}) {
		if mode == repl.ModeOp && repl.MsgKind(env.Payload[0]) == repl.DigestMsg {
			continue
		}
		replies, err := to.Receive(0, from.ID(), env.Payload)
		if err != nil {
			t.Fatalf("mode %d: Receive: %v", mode, err)
		}
		for _, r := range replies {
			if mode != repl.ModeDelta {
				t.Fatalf("mode %d replied to a one-way merge", mode)
			}
			if _, err := from.Receive(0, to.ID(), r.Payload); err != nil {
				t.Fatalf("Receive ack: %v", err)
			}
		}
	}
}

// T11: the same causal history gives the same value in state, delta and op
// mode (D3). Every replica runs the same local ops and merges in all three
// modes; after every step each replica shows one value in all modes, a
// local op applies or is skipped in all of them, and the oracles of the
// modes agree. After everyone merged everyone, all replicas match them.
func TestT11ModeEquivalence(t *testing.T) {
	for _, k := range equivKinds {
		t.Run(k.name, func(t *testing.T) {
			rapid.Check(t, func(t *rapid.T) { checkEquivalence(t, k.kind, k.ops) })
		})
	}
}

func checkEquivalence(t *rapid.T, kind crdt.Kind, ops []workload.OpKind) {
	n := rapid.IntRange(2, 3).Draw(t, "replicas")
	reps := make([][]repl.Replica, len(modes)) // reps[mode][replica]
	oracles := make([]repl.Oracle, len(modes))
	for m, mode := range modes {
		var err error
		if oracles[m], err = repl.NewOracle(kind, mode, repl.Config{}); err != nil {
			t.Fatal(err)
		}
		for i := range n {
			r, err := repl.New(kind, mode, clock.ReplicaID(i+1), repl.Config{})
			if err != nil {
				t.Fatal(err)
			}
			reps[m] = append(reps[m], r)
		}
	}
	same := func(what string) {
		for i := range n {
			want := reps[0][i].ValueBytes()
			for m := range modes {
				if got := reps[m][i].ValueBytes(); !bytes.Equal(got, want) {
					t.Fatalf("%s: replica %d in mode %d shows %x, in state mode %x", what, i+1, modes[m], got, want)
				}
			}
		}
		for m := range modes {
			if !bytes.Equal(oracles[m].ValueBytes(), oracles[0].ValueBytes()) {
				t.Fatalf("%s: oracle of mode %d %x, of state mode %x", what, modes[m], oracles[m].ValueBytes(), oracles[0].ValueBytes())
			}
		}
	}
	var opID uint64
	for range rapid.IntRange(0, 30).Draw(t, "steps") {
		i := rapid.IntRange(0, n-1).Draw(t, "replica")
		if rapid.Bool().Draw(t, "merge") {
			j := rapid.IntRange(0, n-1).Draw(t, "from")
			if j == i {
				continue
			}
			for m, mode := range modes {
				mergeInto(t, mode, reps[m][j], reps[m][i])
			}
			same("merge")
			continue
		}
		opID++
		op := workload.Op{
			ID: opID, Replica: clock.ReplicaID(i + 1), Kind: rapid.SampledFrom(ops).Draw(t, "kind"), N: 1,
			Elem:  rapid.SampledFrom([]string{"a", "b", "c"}).Draw(t, "elem"),
			Field: rapid.SampledFrom([]string{"name", "qty", "note"}).Draw(t, "field"),
			Value: rapid.SliceOfN(rapid.Byte(), 0, 3).Draw(t, "value"),
			Pos:   rapid.Float64Range(0, 0.999).Draw(t, "pos"),
			To:    rapid.Float64Range(0, 0.999).Draw(t, "to"),
		}
		var skipped []bool
		for m := range modes {
			e, err := reps[m][i].Local(op)
			switch {
			case errors.Is(err, repl.ErrNoop):
			case err != nil:
				t.Fatalf("mode %d: Local(%v): %v", modes[m], op.Kind, err)
			default:
				if err := oracles[m].Absorb(e); err != nil {
					t.Fatalf("mode %d: Absorb: %v", modes[m], err)
				}
			}
			skipped = append(skipped, err != nil)
		}
		for m := range modes {
			if skipped[m] != skipped[0] {
				t.Fatalf("op %v skipped in mode %d: %v, in state mode: %v", op.Kind, modes[m], skipped[m], skipped[0])
			}
		}
		same("local op")
	}
	for range 2 {
		for i := range n {
			for j := range n {
				if i != j {
					for m, mode := range modes {
						mergeInto(t, mode, reps[m][j], reps[m][i])
					}
				}
			}
		}
	}
	same("full merge")
	for m := range modes {
		for i, r := range reps[m] {
			if !bytes.Equal(r.ValueBytes(), oracles[m].ValueBytes()) {
				t.Fatalf("mode %d: replica %d %x after everyone merged, oracle %x", modes[m], i+1, r.ValueBytes(), oracles[m].ValueBytes())
			}
		}
	}
}
