package repl

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/repl/causal"
	"github.com/StanislavSizhuk/crdtsim/repl/deltasync"
)

// MsgKind is the first byte of every payload.
type MsgKind uint8

// Message kinds (tech.md §6.2).
const (
	StateMsg  MsgKind = iota + 1 // State []byte; state mode
	DeltaMsg                     // Seq uint64, Full bool, Delta []byte; delta mode
	AckMsg                       // Seq uint64; delta mode
	OpsMsg                       // Ops []EncodedOp; op mode
	DigestMsg                    // VV VersionVector; op mode
)

// String returns the short name used in metric names, such as
// traffic_bytes_state.
func (k MsgKind) String() string {
	switch k {
	case StateMsg:
		return "state"
	case DeltaMsg:
		return "delta"
	case AckMsg:
		return "ack"
	case OpsMsg:
		return "ops"
	case DigestMsg:
		return "digest"
	default:
		return fmt.Sprintf("msg%d", uint8(k))
	}
}

// EncodedOp is one op with its causal metadata, as OpsMsg carries it:
// Dot, Deps (the origin's version vector right before the op) and Body. It
// is the op type of the causal layer, which cannot import repl.
type EncodedOp = causal.Op

func encodeStateMsg(state []byte) []byte {
	var w codec.Writer
	w.Byte(byte(StateMsg))
	w.Bytes(state)
	return w.Data()
}

// decodeStateMsg returns a copy of the state carried by a StateMsg, so the
// receiver keeps no reference to the payload.
func decodeStateMsg(payload []byte) ([]byte, error) {
	r := codec.NewReader(payload)
	if k := MsgKind(r.Byte()); r.Err() == nil && k != StateMsg {
		r.Fail("message kind %s, want %s", k, StateMsg)
	}
	state := r.Bytes()
	if err := r.Finish(); err != nil {
		return nil, fmt.Errorf("repl: decode StateMsg: %w", err)
	}
	return state, nil
}

// encodeDeltaMsg frames a delta interval or a full state: kind byte, Seq,
// Full, then Delta as length-prefixed bytes (tech.md §6.2).
func encodeDeltaMsg(m deltasync.Msg) []byte {
	var w codec.Writer
	w.Byte(byte(DeltaMsg))
	w.Uvarint(m.Seq)
	w.Bool(m.Full)
	w.Bytes(m.Delta)
	return w.Data()
}

func encodeAckMsg(seq uint64) []byte {
	var w codec.Writer
	w.Byte(byte(AckMsg))
	w.Uvarint(seq)
	return w.Data()
}

// decodeDeltaPayload decodes a DeltaMsg or an AckMsg, the two messages of
// the delta protocol. For an AckMsg only seq is set. The delta is a copy, so
// the receiver keeps no reference to the payload.
func decodeDeltaPayload(payload []byte) (kind MsgKind, m deltasync.Msg, err error) {
	r := codec.NewReader(payload)
	kind = MsgKind(r.Byte())
	switch {
	case r.Err() != nil:
	case kind == DeltaMsg:
		m.Seq = r.Uvarint()
		m.Full = r.Bool()
		m.Delta = r.Bytes()
	case kind == AckMsg:
		m.Seq = r.Uvarint()
	default:
		r.Fail("message kind %s, want %s or %s", kind, DeltaMsg, AckMsg)
	}
	if err := r.Finish(); err != nil {
		return 0, deltasync.Msg{}, fmt.Errorf("repl: decode %s message: %w", kind, err)
	}
	return kind, m, nil
}

// encodeOpsMsg frames a non-empty list of ops: kind byte, then the ops as a
// collection of op elements, in the given order (tech.md §6.2).
func encodeOpsMsg(ops []EncodedOp) []byte {
	var w codec.Writer
	w.Byte(byte(OpsMsg))
	w.Count(len(ops))
	for _, op := range ops {
		op.Encode(&w)
	}
	return w.Data()
}

func encodeDigestMsg(vv clock.VersionVector) []byte {
	var w codec.Writer
	w.Byte(byte(DigestMsg))
	w.VersionVector(vv)
	return w.Data()
}

// minOpSize is the shortest op element: a dot of two one-byte uvarints, an
// empty version vector and an empty body.
const minOpSize = 4

// decodeOpPayload decodes an OpsMsg or a DigestMsg, the two messages of the
// op protocol. For an OpsMsg only ops is set, for a DigestMsg only vv. The
// ops are copies, so the receiver keeps no reference to the payload. An
// OpsMsg without ops is corrupt: no replica sends one.
func decodeOpPayload(payload []byte) (kind MsgKind, ops []EncodedOp, vv clock.VersionVector, err error) {
	r := codec.NewReader(payload)
	kind = MsgKind(r.Byte())
	switch {
	case r.Err() != nil:
	case kind == OpsMsg:
		n := r.Count(minOpSize)
		if r.Err() == nil && n == 0 {
			r.Fail("OpsMsg without ops")
		}
		ops = make([]EncodedOp, 0, n)
		for range n {
			if op := causal.DecodeOp(r); r.Err() == nil {
				ops = append(ops, op)
			}
		}
	case kind == DigestMsg:
		vv = r.VersionVector()
	default:
		r.Fail("message kind %s, want %s or %s", kind, OpsMsg, DigestMsg)
	}
	if err := r.Finish(); err != nil {
		return 0, nil, nil, fmt.Errorf("repl: decode %s message: %w", kind, err)
	}
	return kind, ops, vv, nil
}
