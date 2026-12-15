package opsync

import (
	"slices"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim_go/repl/causal"
)

type Send struct {
	To     clock.ReplicaID
	Ops    []causal.Op
	Digest clock.VersionVector
}

type Replica struct {
	layer *causal.Layer
	sent  map[clock.ReplicaID]clock.VersionVector
	// index[r][n-1] is the log position of op (r, n). Ops of one origin are
	// logged in counter order without gaps, so the ops missing from a vector are
	// a suffix of each origin's list.
	index   map[clock.ReplicaID][]int
	indexed int
}

func New(self clock.ReplicaID, apply func(causal.Op) error) *Replica {
	return &Replica{
		layer: causal.New(self, apply),
		sent:  map[clock.ReplicaID]clock.VersionVector{},
		index: map[clock.ReplicaID][]int{},
	}
}

func (r *Replica) Local(body []byte) (causal.Op, error) {
	defer r.reindex()
	return r.layer.Local(body)
}

func (r *Replica) Receive(ops []causal.Op) error {
	defer r.reindex()
	for _, op := range ops {
		if err := r.layer.Receive(op); err != nil {
			return err
		}
	}
	return nil
}

func (r *Replica) Pull(peer clock.ReplicaID, vv clock.VersionVector) []causal.Op {
	ops := r.missing(vv)
	s := r.peer(peer)
	s.Merge(vv)
	s.Merge(r.layer.VV())
	return ops
}

func (r *Replica) Round(peers []clock.ReplicaID) []Send {
	vv := r.layer.VV()
	sends := make([]Send, len(peers))
	for i, p := range peers {
		s := r.peer(p)
		sends[i] = Send{To: p, Ops: r.missing(s), Digest: vv}
		s.Merge(vv)
	}
	return sends
}

func (r *Replica) VV() clock.VersionVector {
	return r.layer.VV()
}

func (r *Replica) BufferBytes() int {
	return r.layer.Bytes()
}

func (r *Replica) ClockBytes() int {
	var w codec.Writer
	w.VersionVector(r.layer.VV())
	w.Count(len(r.sent))
	for _, p := range codec.SortedKeys(r.sent) {
		w.Uvarint(uint64(p))
		w.VersionVector(r.sent[p])
	}
	return len(w.Data())
}

func (r *Replica) peer(p clock.ReplicaID) clock.VersionVector {
	s, ok := r.sent[p]
	if !ok {
		s = clock.VersionVector{}
		r.sent[p] = s
	}
	return s
}

func (r *Replica) missing(v clock.VersionVector) []causal.Op {
	var pos []int
	for _, origin := range codec.SortedKeys(r.index) {
		idx := r.index[origin]
		if have := v.Get(origin); have < uint64(len(idx)) {
			pos = append(pos, idx[have:]...)
		}
	}
	if len(pos) == 0 {
		return nil
	}
	slices.Sort(pos)
	log := r.layer.Log()
	ops := make([]causal.Op, len(pos))
	for i, p := range pos {
		ops[i] = log[p]
	}
	return ops
}

func (r *Replica) reindex() {
	log := r.layer.Log()
	for ; r.indexed < len(log); r.indexed++ {
		o := log[r.indexed].Dot.Replica
		r.index[o] = append(r.index[o], r.indexed)
	}
}
