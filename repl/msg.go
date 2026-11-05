package repl

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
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
