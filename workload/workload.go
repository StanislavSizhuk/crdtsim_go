package workload

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
)

type OpKind uint8

const (
	OpInc OpKind = iota + 1
	OpDec
	OpSet
	OpAdd
	OpRemove
	OpPut
	OpDelete
	OpInsert
	OpDeleteAt
	OpMove
	OpAddRecord
	OpDeleteRecord
	OpEditField
	OpMoveRecord
)

var opNames = [...]string{
	"inc", "dec", "set", "add", "remove", "put", "delete", "insert", "delete_at", "move",
	"add_record", "delete_record", "edit_field", "move_record",
}

func (k OpKind) String() string {
	if k >= 1 && int(k) <= len(opNames) {
		return opNames[k-1]
	}
	return "OpKind(" + strconv.Itoa(int(k)) + ")"
}

func ParseOpKind(name string) (OpKind, error) {
	if i := slices.Index(opNames[:], name); i >= 0 {
		return OpKind(i + 1), nil
	}
	return 0, fmt.Errorf("workload: unknown op kind %q", name)
}

var fieldNames = [...]string{"name", "qty", "status", "note"}

type Op struct {
	ID      uint64
	At      int64
	Replica clock.ReplicaID
	Kind    OpKind
	N       int64
	Elem    string
	Field   string
	Value   []byte
	Pos     float64
	To      float64
}

type Params struct {
	Kind          crdt.Kind
	Replicas      int
	OpsPerReplica int
	Duration      int64
	Mix           map[OpKind]float64
	KeySpace      int
	ValueSize     int
}

// Generate draws the op times of each replica from a Poisson process
// conditioned on the op count.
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

func elem(keySpace int, rng *rand.Rand) string {
	return "k" + strconv.Itoa(rng.IntN(keySpace))
}

// value starts with the op ID, so every written value is unique and the lost
// update metric can find the op behind it.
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
