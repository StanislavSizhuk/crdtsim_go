package hub

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// MaxClockJump is the largest step a push may move the Lamport time of a
// page forward. A timestamp near MaxUint64 would overflow the clock of every
// client, so the page rejects a push that jumps further (tech.md §22.9).
const MaxClockJump = 1 << 32

// MsgKind is the first byte of every hub message.
type MsgKind uint8

// Message kinds in the order of tech.md §22.9.
const (
	HelloMsg   MsgKind = iota + 1 // client → server: the first message of a connection
	PushMsg                       // client → server: one local delta
	PushAckMsg                    // server → client: the log position of a push
	UpdateMsg                     // server → client: deltas of others, or the full state
	ErrorMsg                      // server → client: the reason the server closes
)

var msgKindNames = [...]string{HelloMsg: "hello", PushMsg: "push", PushAckMsg: "push_ack", UpdateMsg: "update", ErrorMsg: "error"}

// String returns the lowercase name of the kind.
func (k MsgKind) String() string {
	if k >= HelloMsg && k <= ErrorMsg {
		return msgKindNames[k]
	}
	return fmt.Sprintf("MsgKind(%d)", uint8(k))
}

// ErrCode is the reason carried by an Error message.
type ErrCode uint8

// Error codes in the order of tech.md §22.9.
const (
	Corrupt   ErrCode = iota + 1 // undecodable input, or a push no honest client makes
	Forbidden                    // not a device of the user, or no edit access
	PageGone                     // the page was deleted
	TooLarge                     // the push would make the page larger than its limit
	Auth                         // the session ended
	Internal                     // a server failure, such as a failed commit
	Protocol                     // no Hello first, or a second Hello
)

var errCodeNames = [...]string{
	Corrupt: "corrupt", Forbidden: "forbidden", PageGone: "page_gone", TooLarge: "too_large",
	Auth: "auth", Internal: "internal", Protocol: "protocol",
}

// String returns the lowercase name of the code.
func (c ErrCode) String() string {
	if c >= Corrupt && c <= Protocol {
		return errCodeNames[c]
	}
	return fmt.Sprintf("ErrCode(%d)", uint8(c))
}

// Msg is one hub message, one WebSocket binary frame: the kind byte, then
// the fields in the encoding of tech.md §5.2.
type Msg interface {
	Kind() MsgKind
	Encode() []byte
}

// Hello opens a connection: the device, the epoch of its last sync (0 if it
// never synced) and the last log position it applied.
type Hello struct {
	Replica clock.ReplicaID
	Epoch   uint64
	After   uint64
}

// Push carries one local delta of a client, an encoded ListDoc state. ID
// ascends per client and page, so the client can match the PushAck.
type Push struct {
	ID    uint64
	Delta []byte
}

// PushAck answers a Push with its log position, or 0 if it held nothing new.
type PushAck struct {
	ID  uint64
	Seq uint64
}

// Update brings a client to log position Seq of the page in epoch Epoch:
// the deltas of others since its position, or with Full the whole state.
type Update struct {
	Epoch uint64
	Seq   uint64
	Full  bool
	Delta []byte
}

// Error tells the client why the server closes the connection.
type Error struct {
	Code ErrCode
	Text string
}

// Kind returns HelloMsg.
func (Hello) Kind() MsgKind { return HelloMsg }

// Kind returns PushMsg.
func (Push) Kind() MsgKind { return PushMsg }

// Kind returns PushAckMsg.
func (PushAck) Kind() MsgKind { return PushAckMsg }

// Kind returns UpdateMsg.
func (Update) Kind() MsgKind { return UpdateMsg }

// Kind returns ErrorMsg.
func (Error) Kind() MsgKind { return ErrorMsg }

// Encode returns the kind byte, Replica, Epoch and After.
func (m Hello) Encode() []byte {
	var w codec.Writer
	w.Byte(byte(HelloMsg))
	w.Uvarint(uint64(m.Replica))
	w.Uvarint(m.Epoch)
	w.Uvarint(m.After)
	return w.Data()
}

// Encode returns the kind byte, ID and Delta as bytes.
func (m Push) Encode() []byte {
	var w codec.Writer
	w.Byte(byte(PushMsg))
	w.Uvarint(m.ID)
	w.Bytes(m.Delta)
	return w.Data()
}

// Encode returns the kind byte, ID and Seq.
func (m PushAck) Encode() []byte {
	var w codec.Writer
	w.Byte(byte(PushAckMsg))
	w.Uvarint(m.ID)
	w.Uvarint(m.Seq)
	return w.Data()
}

// Encode returns the kind byte, Epoch, Seq, Full and Delta as bytes.
func (m Update) Encode() []byte {
	var w codec.Writer
	w.Byte(byte(UpdateMsg))
	w.Uvarint(m.Epoch)
	w.Uvarint(m.Seq)
	w.Bool(m.Full)
	w.Bytes(m.Delta)
	return w.Data()
}

// Encode returns the kind byte, the code byte and Text.
func (m Error) Encode() []byte {
	var w codec.Writer
	w.Byte(byte(ErrorMsg))
	w.Byte(byte(m.Code))
	w.Text(m.Text)
	return w.Data()
}

// DecodeMsg decodes one message strictly: a known kind, the canonical
// encoding of its fields, the ranges of tech.md §22.9 (Replica ≥ 1, push
// IDs ≥ 1, Update.Epoch ≥ 1, a known error code) and no trailing bytes. It
// returns a value of the message type. Delta is a copy of the input, still
// encoded: Page.Push and Client.Receive decode it as a ListDoc state, so it
// is decoded once. Every error wraps codec.ErrCorrupt.
func DecodeMsg(b []byte) (Msg, error) {
	r := codec.NewReader(b)
	kind := MsgKind(r.Byte())
	var m Msg
	switch {
	case r.Err() != nil:
	case kind == HelloMsg:
		h := Hello{Replica: r.ReplicaID(), Epoch: r.Uvarint(), After: r.Uvarint()}
		if r.Err() == nil && h.Replica == 0 {
			r.Fail("hello from replica 0, the relay")
		}
		m = h
	case kind == PushMsg:
		p := Push{ID: r.Uvarint(), Delta: r.Bytes()}
		if r.Err() == nil && p.ID == 0 {
			r.Fail("push ID 0")
		}
		m = p
	case kind == PushAckMsg:
		a := PushAck{ID: r.Uvarint(), Seq: r.Uvarint()}
		if r.Err() == nil && a.ID == 0 {
			r.Fail("push ack of ID 0")
		}
		m = a
	case kind == UpdateMsg:
		u := Update{Epoch: r.Uvarint(), Seq: r.Uvarint(), Full: r.Bool(), Delta: r.Bytes()}
		if r.Err() == nil && u.Epoch == 0 {
			r.Fail("update of epoch 0")
		}
		m = u
	case kind == ErrorMsg:
		e := Error{Code: ErrCode(r.Byte()), Text: r.Text()}
		if r.Err() == nil && (e.Code < Corrupt || e.Code > Protocol) {
			r.Fail("unknown error code %d", e.Code)
		}
		m = e
	default:
		r.Fail("unknown message kind %d", kind)
	}
	if err := r.Finish(); err != nil {
		return nil, fmt.Errorf("hub: decode message: %w", err)
	}
	return m, nil
}
