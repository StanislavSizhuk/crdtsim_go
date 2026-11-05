package workload_test

import (
	"encoding/binary"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

func rng(seed uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, 0))
}

func genParams(t *rapid.T) workload.Params {
	return workload.Params{
		Kind:          crdt.KindGCounter,
		Replicas:      rapid.IntRange(0, 6).Draw(t, "replicas"),
		OpsPerReplica: rapid.IntRange(0, 40).Draw(t, "ops"),
		Duration:      rapid.Int64Range(0, 100_000).Draw(t, "duration"),
		Mix:           map[workload.OpKind]float64{workload.OpInc: 1},
	}
}

// Section 7: the trace is sorted by (At, ID), IDs are unique and increase in
// generation order, every replica issues OpsPerReplica ops inside the window.
func TestGenerateShape(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := genParams(t)
		ops := workload.Generate(p, rng(rapid.Uint64().Draw(t, "seed")))
		if len(ops) != p.Replicas*p.OpsPerReplica {
			t.Fatalf("len = %d, want %d", len(ops), p.Replicas*p.OpsPerReplica)
		}
		perReplica := map[clock.ReplicaID]int{}
		for i, op := range ops {
			if op.ID != uint64(i+1) {
				t.Fatalf("op %d has ID %d, want %d", i, op.ID, i+1)
			}
			if i > 0 && op.At < ops[i-1].At {
				t.Fatalf("op %d at %d precedes op %d at %d", i, op.At, i-1, ops[i-1].At)
			}
			if op.At < 0 || (p.Duration > 0 && op.At >= p.Duration) || (p.Duration == 0 && op.At != 0) {
				t.Fatalf("op at %d outside the window [0, %d)", op.At, p.Duration)
			}
			if op.Replica < 1 || int(op.Replica) > p.Replicas {
				t.Fatalf("replica %d outside 1..%d", op.Replica, p.Replicas)
			}
			perReplica[op.Replica]++
		}
		for r, n := range perReplica {
			if n != p.OpsPerReplica {
				t.Fatalf("replica %d issued %d ops, want %d", r, n, p.OpsPerReplica)
			}
		}
	})
}

// The same parameters and seed give the same trace (D10).
func TestGenerateDeterministic(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := genParams(t)
		p.Mix = map[workload.OpKind]float64{workload.OpInc: 2, workload.OpDec: 1}
		seed := rapid.Uint64().Draw(t, "seed")
		if a, b := workload.Generate(p, rng(seed)), workload.Generate(p, rng(seed)); !reflect.DeepEqual(a, b) {
			t.Fatal("two traces from one seed differ")
		}
	})
}

// Counter ops increment by exactly 1, which T20 relies on.
func TestCounterOps(t *testing.T) {
	p := workload.Params{
		Kind: crdt.KindGCounter, Replicas: 3, OpsPerReplica: 200, Duration: 60_000,
		Mix: map[workload.OpKind]float64{workload.OpInc: 1, workload.OpDec: 1, workload.OpSet: 0},
	}
	seen := map[workload.OpKind]int{}
	for _, op := range workload.Generate(p, rng(1)) {
		seen[op.Kind]++
		if op.N != 1 {
			t.Fatalf("op %d (kind %d) has N = %d, want 1", op.ID, op.Kind, op.N)
		}
	}
	if seen[workload.OpInc] == 0 || seen[workload.OpDec] == 0 || seen[workload.OpSet] != 0 {
		t.Fatalf("kinds drawn = %v, want both Inc and Dec and no zero-weight Set", seen)
	}
}

func TestGenerateRejectsEmptyMix(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("Generate with an empty mix did not panic")
		}
	}()
	workload.Generate(workload.Params{Replicas: 1, OpsPerReplica: 1, Duration: 10}, rng(1))
}

// allKinds is a mix of every op kind with equal weights.
func allKinds() map[workload.OpKind]float64 {
	mix := map[workload.OpKind]float64{}
	for k := workload.OpInc; k <= workload.OpMoveRecord; k++ {
		mix[k] = 1
	}
	return mix
}

func genPayloadParams(t *rapid.T) workload.Params {
	p := genParams(t)
	p.Mix = allKinds()
	p.KeySpace = rapid.IntRange(1, 50).Draw(t, "keySpace")
	p.ValueSize = rapid.IntRange(0, 20).Draw(t, "valueSize")
	return p
}

// The names of section 12.1, which the config mix and the JSONL trace use.
func TestOpKindNames(t *testing.T) {
	names := []string{
		"inc", "dec", "set", "add", "remove", "put", "delete", "insert", "delete_at", "move",
		"add_record", "delete_record", "edit_field", "move_record",
	}
	for i, name := range names {
		k := workload.OpKind(i + 1)
		if got := k.String(); got != name {
			t.Errorf("OpKind(%d).String() = %q, want %q", k, got, name)
		}
		if got, err := workload.ParseOpKind(name); err != nil || got != k {
			t.Errorf("ParseOpKind(%q) = %d, %v; want %d", name, got, err, k)
		}
	}
	for _, bad := range []string{"", "Inc", "add-record", "OpKind(15)"} {
		if _, err := workload.ParseOpKind(bad); err == nil {
			t.Errorf("ParseOpKind(%q) succeeded", bad)
		}
	}
	if s := workload.OpKind(0).String(); slices.Contains(names, s) {
		t.Errorf("OpKind(0).String() = %q, a valid name", s)
	}
}

// opFields is the table of section 7: the payload fields each op kind uses.
var opFields = map[workload.OpKind]string{
	workload.OpInc: "N", workload.OpDec: "N",
	workload.OpSet:    "Value",
	workload.OpAdd:    "Elem",
	workload.OpPut:    "Elem Value",
	workload.OpInsert: "Value Pos", workload.OpAddRecord: "Value Pos",
	workload.OpEditField: "Field Value Pos",
	workload.OpRemove:    "Pos", workload.OpDelete: "Pos", workload.OpDeleteAt: "Pos", workload.OpDeleteRecord: "Pos",
	workload.OpMove: "Pos To", workload.OpMoveRecord: "Pos To",
}

// Section 7: every op carries exactly the fields of its kind, drawn from
// their ranges; the value starts with the op ID and has ValueSize bytes
// after it.
func TestGenerateFields(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := genPayloadParams(t)
		for _, op := range workload.Generate(p, rng(rapid.Uint64().Draw(t, "seed"))) {
			uses := strings.Fields(opFields[op.Kind])
			has := func(f string) bool { return slices.Contains(uses, f) }
			if has("N") != (op.N == 1) || (!has("N") && op.N != 0) {
				t.Fatalf("op %d (%s): N = %d", op.ID, op.Kind, op.N)
			}
			if has("Elem") {
				i, err := strconv.Atoi(strings.TrimPrefix(op.Elem, "k"))
				if !strings.HasPrefix(op.Elem, "k") || err != nil || i < 0 || i >= p.KeySpace || op.Elem != "k"+strconv.Itoa(i) {
					t.Fatalf("op %d (%s): elem %q outside k0..k%d", op.ID, op.Kind, op.Elem, p.KeySpace-1)
				}
			} else if op.Elem != "" {
				t.Fatalf("op %d (%s): unexpected elem %q", op.ID, op.Kind, op.Elem)
			}
			if has("Field") != slices.Contains([]string{"name", "qty", "status", "note"}, op.Field) || (!has("Field") && op.Field != "") {
				t.Fatalf("op %d (%s): field %q", op.ID, op.Kind, op.Field)
			}
			if has("Value") {
				if len(op.Value) != 8+p.ValueSize || binary.BigEndian.Uint64(op.Value) != op.ID {
					t.Fatalf("op %d (%s): value %x, want the ID and %d bytes", op.ID, op.Kind, op.Value, p.ValueSize)
				}
			} else if op.Value != nil {
				t.Fatalf("op %d (%s): unexpected value %x", op.ID, op.Kind, op.Value)
			}
			if (has("Pos") && !(op.Pos >= 0 && op.Pos < 1)) || (!has("Pos") && op.Pos != 0) {
				t.Fatalf("op %d (%s): pos %v", op.ID, op.Kind, op.Pos)
			}
			if (has("To") && !(op.To >= 0 && op.To < 1)) || (!has("To") && op.To != 0) {
				t.Fatalf("op %d (%s): to %v", op.ID, op.Kind, op.To)
			}
		}
	})
}

// T4.1 criterion: the same seed gives the same trace, payload included.
// Params.Kind does not change it, so all kinds of a config share one trace
// (section 7).
func TestGeneratePayloadDeterministic(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := genPayloadParams(t)
		seed := rapid.Uint64().Draw(t, "seed")
		a := workload.Generate(p, rng(seed))
		if b := workload.Generate(p, rng(seed)); !reflect.DeepEqual(a, b) {
			t.Fatal("two traces from one seed differ")
		}
		other := p
		other.Kind = crdt.Kind(rapid.IntRange(1, int(crdt.KindBaselineLWW)).Draw(t, "kind"))
		if b := workload.Generate(other, rng(seed)); !reflect.DeepEqual(a, b) {
			t.Fatalf("kind %d and %d give different traces", p.Kind, other.Kind)
		}
	})
}

// Counter ops draw no payload (section 7), so a counter trace does not
// depend on the key space or the value size.
func TestCounterTraceIgnoresPayloadParams(t *testing.T) {
	p := workload.Params{
		Kind: crdt.KindPNCounter, Replicas: 4, OpsPerReplica: 50, Duration: 60_000,
		Mix: map[workload.OpKind]float64{workload.OpInc: 2, workload.OpDec: 1},
	}
	base := workload.Generate(p, rng(7))
	p.KeySpace, p.ValueSize = 100, 32
	if got := workload.Generate(p, rng(7)); !reflect.DeepEqual(got, base) {
		t.Error("key space or value size changed a counter trace")
	}
}

// Over a long trace the draws cover their ranges: every field, every key of
// a small key space, and random value bytes after the ID.
func TestGenerateCoversRanges(t *testing.T) {
	p := workload.Params{
		Replicas: 4, OpsPerReplica: 500, Duration: 3_600_000, KeySpace: 5, ValueSize: 16,
		Mix: map[workload.OpKind]float64{workload.OpPut: 1, workload.OpEditField: 1},
	}
	fields, keys := map[string]bool{}, map[string]bool{}
	tails := map[string]bool{}
	for _, op := range workload.Generate(p, rng(3)) {
		switch op.Kind {
		case workload.OpPut:
			keys[op.Elem] = true
		case workload.OpEditField:
			fields[op.Field] = true
		}
		tails[string(op.Value[8:])] = true
	}
	if len(fields) != 4 || len(keys) != 5 {
		t.Errorf("drew fields %v and keys %v, want all 4 and all 5", fields, keys)
	}
	if len(tails) < 990 {
		t.Errorf("only %d distinct value tails among 1000 ops", len(tails))
	}
}

// Add and put draw from the key space, so Generate rejects an empty one
// unless their weight is 0.
func TestGenerateRejectsEmptyKeySpace(t *testing.T) {
	for _, k := range []workload.OpKind{workload.OpAdd, workload.OpPut} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s with key space 0 did not panic", k)
				}
			}()
			workload.Generate(workload.Params{Replicas: 1, OpsPerReplica: 1, Duration: 10,
				Mix: map[workload.OpKind]float64{k: 1}}, rng(1))
		}()
	}
	workload.Generate(workload.Params{Replicas: 1, OpsPerReplica: 1, Duration: 10,
		Mix: map[workload.OpKind]float64{workload.OpAdd: 0, workload.OpRemove: 1}}, rng(1))
}
