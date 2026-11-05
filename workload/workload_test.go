package workload_test

import (
	"math/rand/v2"
	"reflect"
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
