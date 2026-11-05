package workload

import (
	"cmp"
	"math/rand/v2"
	"slices"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
)

// OpKind is the kind of a user operation in a trace.
type OpKind uint8

// Operation kinds, grouped by the CRDT kind they apply to.
const (
	OpInc OpKind = iota + 1 // counters
	OpDec
	OpSet // register
	OpAdd // set
	OpRemove
	OpPut // map
	OpDelete
	OpInsert // list
	OpDeleteAt
	OpMove
	OpAddRecord // listdoc
	OpDeleteRecord
	OpEditField
	OpMoveRecord
)

// Op is one user operation of a trace. It does not depend on replica state:
// positions are fractions resolved against the local view at execution time,
// so one trace serves every mode and the baseline.
type Op struct {
	ID      uint64 // global, unique, increasing in generation order
	At      int64  // model time, ms
	Replica clock.ReplicaID
	Kind    OpKind
	N       int64   // counters
	Elem    string  // set; map key
	Field   string  // listdoc
	Value   []byte  // first 8 bytes = ID (big-endian), then random bytes
	Pos     float64 // [0,1): target index = floor(Pos * len(localView))
	To      float64 // [0,1): move target
}

// Params describe a trace.
type Params struct {
	Kind          crdt.Kind
	Replicas      int
	OpsPerReplica int
	Duration      int64              // ms, window for op timestamps
	Mix           map[OpKind]float64 // weights, normalized
	KeySpace      int                // universe of elements/keys
	ValueSize     int                // bytes after the 8-byte ID
}

// Generate returns the trace of p, sorted by (At, ID). Replicas are numbered
// 1..p.Replicas. Every replica issues exactly OpsPerReplica ops at the times
// of a Poisson process conditioned on that count: exponential intervals
// scaled to fit the Duration window.
//
// The trace depends only on p and rng. Counter ops increment by 1, so the
// exact counter value of a trace is its number of OpInc minus OpDec.
// Generate panics if p.Mix has no positive weight: callers validate configs.
func Generate(p Params, rng *rand.Rand) []Op {
	kinds, cum := mixTable(p.Mix)

	type slot struct {
		at      int64
		replica clock.ReplicaID
		seq     int
	}
	slots := make([]slot, 0, p.Replicas*p.OpsPerReplica)
	for r := 1; r <= p.Replicas; r++ {
		for i, at := range arrivals(p.OpsPerReplica, p.Duration, rng) {
			slots = append(slots, slot{at: at, replica: clock.ReplicaID(r), seq: i})
		}
	}
	slices.SortFunc(slots, func(a, b slot) int {
		return cmp.Or(cmp.Compare(a.at, b.at), cmp.Compare(a.replica, b.replica), cmp.Compare(a.seq, b.seq))
	})

	ops := make([]Op, len(slots))
	for i, s := range slots {
		op := Op{ID: uint64(i + 1), At: s.at, Replica: s.replica, Kind: pickKind(kinds, cum, rng)}
		if op.Kind == OpInc || op.Kind == OpDec {
			op.N = 1
		}
		ops[i] = op
	}
	return ops
}

// arrivals returns n sorted times in [0, window): the partial sums of n+1
// exponential intervals, scaled so that all n+1 intervals span the window.
func arrivals(n int, window int64, rng *rand.Rand) []int64 {
	if n <= 0 {
		return nil
	}
	sums := make([]float64, n+1)
	var total float64
	for i := range sums {
		total += rng.ExpFloat64()
		sums[i] = total
	}
	times := make([]int64, n)
	for i := range times {
		times[i] = min(int64(float64(window)*sums[i]/total), max(window-1, 0))
	}
	return times
}

// mixTable returns the kinds of the mix in ascending order with cumulative
// weights. The fixed order keeps map iteration out of the trace.
func mixTable(mix map[OpKind]float64) ([]OpKind, []float64) {
	kinds := make([]OpKind, 0, len(mix))
	for k, w := range mix {
		if w > 0 {
			kinds = append(kinds, k)
		}
	}
	if len(kinds) == 0 {
		panic("workload: mix has no positive weight")
	}
	slices.Sort(kinds)
	cum := make([]float64, len(kinds))
	var total float64
	for i, k := range kinds {
		total += mix[k]
		cum[i] = total
	}
	return kinds, cum
}

func pickKind(kinds []OpKind, cum []float64, rng *rand.Rand) OpKind {
	u := rng.Float64() * cum[len(cum)-1]
	for i, c := range cum {
		if u < c {
			return kinds[i]
		}
	}
	return kinds[len(kinds)-1]
}
