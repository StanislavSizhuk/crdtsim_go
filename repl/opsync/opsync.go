package opsync

import (
	"slices"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/repl/causal"
)

// Send is one anti-entropy round towards one peer: the push of the log ops
// the peer is not known to have and the digest that lets it pull the rest.
type Send struct {
	To clock.ReplicaID
	// Ops are the log ops missing from Sent[To], in log order. Empty: the
	// round sends no OpsMsg.
	Ops []causal.Op
	// Digest is the version vector of the delivered ops. It is shared by
	// the sends of one round and must not be modified.
	Digest clock.VersionVector
}

// Replica is the protocol state of one op-based replica (tech.md §6.3): the
// causal layer with its log, and the table Sent of what each peer is known
// to have.
//
// Like the other protocol packages it deals in ops and version vectors, not
// in wire messages: package repl frames them as OpsMsg and DigestMsg.
type Replica struct {
	layer *causal.Layer
	// sent is Sent: per peer, the ops it was sent or reported in a digest.
	sent map[clock.ReplicaID]clock.VersionVector
	// index[r][n-1] is the log position of op (r, n). The delivery rule
	// logs the ops of an origin in counter order without gaps, so the ops
	// missing from a vector are a suffix of every origin's list.
	index map[clock.ReplicaID][]int
	// indexed is the number of log entries already in index.
	indexed int
}

// New returns the replica self with nothing delivered. apply applies one
// delivered op to the replica's CRDT; a nil apply makes the op-mode relay,
// which stores and forwards ops without applying them (D12).
func New(self clock.ReplicaID, apply func(causal.Op) error) *Replica {
	return &Replica{
		layer: causal.New(self, apply),
		sent:  map[clock.ReplicaID]clock.VersionVector{},
		index: map[clock.ReplicaID][]int{},
	}
}

// Local issues an op of this replica with the given body through the causal
// layer, which applies and logs it.
func (r *Replica) Local(body []byte) (causal.Op, error) {
	defer r.reindex()
	return r.layer.Local(body)
}

// Receive passes the ops of one OpsMsg to the causal layer in message order.
// Duplicates are dropped, ops that are not ready wait. It stops at the first
// error; the ops before it stay delivered or waiting.
func (r *Replica) Receive(ops []causal.Op) error {
	defer r.reindex()
	for _, op := range ops {
		if err := r.layer.Receive(op); err != nil {
			return err
		}
	}
	return nil
}

// Pull answers a DigestMsg vv from peer with the log ops missing from vv,
// in log order. The peer holds vv and will hold the rest of the log, so
// both go into Sent[peer] and the next push skips them.
func (r *Replica) Pull(peer clock.ReplicaID, vv clock.VersionVector) []causal.Op {
	ops := r.missing(vv)
	s := r.peer(peer)
	s.Merge(vv)
	s.Merge(r.layer.VV())
	return ops
}

// Round returns one round of the op protocol, in peers order: to every peer
// the log ops missing from Sent[peer] (push) and the version vector of the
// delivered ops (pull). Every peer is then known to have the whole log.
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

// VV returns a copy of the version vector of the delivered ops.
func (r *Replica) VV() clock.VersionVector {
	return r.layer.VV()
}

// BufferBytes is the encoded size of the logged and the waiting ops
// (tech.md §6.1).
func (r *Replica) BufferBytes() int {
	return r.layer.Bytes()
}

// ClockBytes is the size of VV in the version vector encoding plus the
// table Sent as a collection of (peer, version vector) by ascending peer
// (tech.md §6.1).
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

// peer returns Sent[p], creating an empty entry for a new peer.
func (r *Replica) peer(p clock.ReplicaID) clock.VersionVector {
	s, ok := r.sent[p]
	if !ok {
		s = clock.VersionVector{}
		r.sent[p] = s
	}
	return s
}

// missing returns the log ops whose dots v does not contain, in log order.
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

// reindex adds the log entries delivered since the last call to index.
func (r *Replica) reindex() {
	log := r.layer.Log()
	for ; r.indexed < len(log); r.indexed++ {
		o := log[r.indexed].Dot.Replica
		r.index[o] = append(r.index[o], r.indexed)
	}
}
