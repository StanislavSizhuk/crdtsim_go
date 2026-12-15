package hub

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

// MaxClockJump caps how far a push may move the page's Lamport time: a
// timestamp near MaxUint64 would overflow every client's clock.
const MaxClockJump = 1 << 32

type MsgKind uint8

const (
	HelloMsg MsgKind = iota + 1
	PushMsg
	PushAckMsg
	UpdateMsg
	ErrorMsg
)

var msgKindNames = [...]string{HelloMsg: "hello", PushMsg: "push", PushAckMsg: "push_ack", UpdateMsg: "update", ErrorMsg: "error"}

func (k MsgKind) String() string {
	if k >= HelloMsg && k <= ErrorMsg {
		return msgKindNames[k]
	}
	return fmt.Sprintf("MsgKind(%d)", uint8(k))
}

type ErrCode uint8

const (
	Corrupt ErrCode = iota + 1
	Forbidden
	PageGone
	TooLarge
	Auth
	Internal
	Protocol
)

var errCodeNames = [...]string{
	Corrupt: "corrupt", Forbidden: "forbidden", PageGone: "page_gone", TooLarge: "too_large",
	Auth: "auth", Internal: "internal", Protocol: "protocol",
}

func (c ErrCode) String() string {
	if c >= Corrupt && c <= Protocol {
		return errCodeNames[c]
	}
	return fmt.Sprintf("ErrCode(%d)", uint8(c))
}

type Msg interface {
	Kind() MsgKind
	Encode() []byte
}

type Hello struct {
	Replica clock.ReplicaID
	Epoch   uint64
	After   uint64
}

type Push struct {
	ID    uint64
	Delta []byte
}

type PushAck struct {
	ID  uint64
	Seq uint64
}

type Update struct {
	Epoch uint64
	Seq   uint64
	Full  bool
	Delta []byte
}

type Error struct {
	Code ErrCode
	Text string
}

func (Hello) Kind() MsgKind { return HelloMsg }

func (Push) Kind() MsgKind { return PushMsg }

func (PushAck) Kind() MsgKind { return PushAckMsg }

func (Update) Kind() MsgKind { return UpdateMsg }

func (Error) Kind() MsgKind { return ErrorMsg }

func (m Hello) Encode() []byte {
	var w codec.Writer
	w.Byte(byte(HelloMsg))
	w.Uvarint(uint64(m.Replica))
	w.Uvarint(m.Epoch)
	w.Uvarint(m.After)
	return w.Data()
}

func (m Push) Encode() []byte {
	var w codec.Writer
	w.Byte(byte(PushMsg))
	w.Uvarint(m.ID)
	w.Bytes(m.Delta)
	return w.Data()
}

func (m PushAck) Encode() []byte {
	var w codec.Writer
	w.Byte(byte(PushAckMsg))
	w.Uvarint(m.ID)
	w.Uvarint(m.Seq)
	return w.Data()
}

func (m Update) Encode() []byte {
	var w codec.Writer
	w.Byte(byte(UpdateMsg))
	w.Uvarint(m.Epoch)
	w.Uvarint(m.Seq)
	w.Bool(m.Full)
	w.Bytes(m.Delta)
	return w.Data()
}

func (m Error) Encode() []byte {
	var w codec.Writer
	w.Byte(byte(ErrorMsg))
	w.Byte(byte(m.Code))
	w.Text(m.Text)
	return w.Data()
}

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
