package repl

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim_go/repl/causal"
	"github.com/StanislavSizhuk/crdtsim_go/repl/deltasync"
)

type MsgKind uint8

const (
	StateMsg MsgKind = iota + 1
	DeltaMsg
	AckMsg
	OpsMsg
	DigestMsg
)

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

type EncodedOp = causal.Op

func encodeStateMsg(state []byte) []byte {
	var w codec.Writer
	w.Byte(byte(StateMsg))
	w.Bytes(state)
	return w.Data()
}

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

const minOpSize = 4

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
