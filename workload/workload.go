package workload

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"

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

// opNames holds the name of every op kind at index kind−1: the snake_case
// names of the config mix (tech.md §12.1) and of the JSONL trace.
var opNames = [...]string{
	"inc", "dec", "set", "add", "remove", "put", "delete", "insert", "delete_at", "move",
	"add_record", "delete_record", "edit_field", "move_record",
}

// String returns the snake_case name of k, as in the config mix:
// "add_record".
func (k OpKind) String() string {
	if k >= 1 && int(k) <= len(opNames) {
		return opNames[k-1]
	}
	return "OpKind(" + strconv.Itoa(int(k)) + ")"
}

// ParseOpKind returns the op kind with the given name, the inverse of
// String. An unknown name is an error.
func ParseOpKind(name string) (OpKind, error) {
	if i := slices.Index(opNames[:], name); i >= 0 {
		return OpKind(i + 1), nil
	}
	return 0, fmt.Errorf("workload: unknown op kind %q", name)
}

// fieldNames is the closed set of ListDoc fields in the order of tech.md
// §5.4, which edit_field draws from.
var fieldNames = [...]string{"name", "qty", "status", "note"}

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
// scaled to fit the Duration window. Each op gets only the payload fields its
// kind uses (tech.md §7); positions are fractions, so the trace does not
// depend on replica state.
//
// The trace depends only on rng and the fields of p other than Kind: all
// kinds of a config share one trace, which lets M7 compare the CRDT and the
// baseline on the same ops. Counter ops increment by 1, so the exact counter
// value of a trace is its number of OpInc minus OpDec. Generate panics if
// p.Mix has no positive weight, or gives OpAdd or OpPut a positive weight
// with a KeySpace below 1: callers validate configs.
func Generate(p Params, rng *rand.Rand) []Op {
	kinds, cum := mixTable(p.Mix)
	if p.KeySpace < 1 && (slices.Contains(kinds, OpAdd) || slices.Contains(kinds, OpPut)) {
		panic("workload: add and put need a key space of at least 1")
	}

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
		p.fill(&op, rng)
		ops[i] = op
	}
	return ops
}

// fill draws the payload fields that op's kind uses, in struct field order
// (tech.md §7). Counter ops draw nothing, so counter traces depend only on
// the times and kinds.
func (p Params) fill(op *Op, rng *rand.Rand) {
	switch op.Kind {
	case OpInc, OpDec:
		op.N = 1
	case OpSet:
		op.Value = value(op.ID, p.ValueSize, rng)
	case OpAdd:
		op.Elem = elem(p.KeySpace, rng)
	case OpPut:
		op.Elem = elem(p.KeySpace, rng)
		op.Value = value(op.ID, p.ValueSize, rng)
	case OpInsert, OpAddRecord:
		op.Value = value(op.ID, p.ValueSize, rng)
		op.Pos = rng.Float64()
	case OpEditField:
		op.Field = fieldNames[rng.IntN(len(fieldNames))]
		op.Value = value(op.ID, p.ValueSize, rng)
		op.Pos = rng.Float64()
	case OpRemove, OpDelete, OpDeleteAt, OpDeleteRecord:
		op.Pos = rng.Float64()
	case OpMove, OpMoveRecord:
		op.Pos = rng.Float64()
		op.To = rng.Float64()
	}
}

// elem draws one of keySpace elements or keys, "k0" … "k<keySpace−1>".
func elem(keySpace int, rng *rand.Rand) string {
	return "k" + strconv.Itoa(rng.IntN(keySpace))
}

// value returns the op ID as 8 big-endian bytes followed by size random
// bytes. The ID prefix makes every written value unique and lets M7 find
// the op behind a value.
func value(id uint64, size int, rng *rand.Rand) []byte {
	size = max(size, 0)
	v := binary.BigEndian.AppendUint64(make([]byte, 0, 8+size), id)
	var word [8]byte
	for len(v) < 8+size {
		binary.BigEndian.PutUint64(word[:], rng.Uint64())
		v = append(v, word[:min(8, 8+size-len(v))]...)
	}
	return v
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
