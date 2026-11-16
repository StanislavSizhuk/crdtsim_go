package hub_test

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
)

// The wire format of tech.md §22.9: one kind byte, then the fields as
// uvarints, bools, bytes and text of §5.2. The expected bytes are written
// out by hand from the table, not by the encoder.
func TestMsgEncoding(t *testing.T) {
	tests := []struct {
		name string
		m    hub.Msg
		kind hub.MsgKind
		want []byte
	}{
		{"hello", hub.Hello{Replica: 3, Epoch: 9, After: 4}, hub.HelloMsg, []byte{1, 3, 9, 4}},
		{"hello never synced", hub.Hello{Replica: 1 << 32 / 2}, hub.HelloMsg, []byte{1, 0x80, 0x80, 0x80, 0x80, 0x08, 0, 0}},
		{"push", hub.Push{ID: 5, Delta: []byte{0xaa, 0xbb}}, hub.PushMsg, []byte{2, 5, 2, 0xaa, 0xbb}},
		{"push ack", hub.PushAck{ID: 5, Seq: 300}, hub.PushAckMsg, []byte{3, 5, 0xac, 0x02}},
		{"push ack of nothing new", hub.PushAck{ID: 1}, hub.PushAckMsg, []byte{3, 1, 0}},
		{"update", hub.Update{Epoch: 7, Seq: 2, Delta: []byte{1}}, hub.UpdateMsg, []byte{4, 7, 2, 0, 1, 1}},
		{"full update", hub.Update{Epoch: 7, Seq: 0, Full: true, Delta: []byte{}}, hub.UpdateMsg, []byte{4, 7, 0, 1, 0}},
		{"error", hub.Error{Code: hub.TooLarge, Text: "big"}, hub.ErrorMsg, []byte{5, 4, 3, 'b', 'i', 'g'}},
		{"error without text", hub.Error{Code: hub.Protocol}, hub.ErrorMsg, []byte{5, 7, 0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.m.Kind() != tt.kind {
				t.Errorf("Kind() = %v, want %v", tt.m.Kind(), tt.kind)
			}
			if got := tt.m.Encode(); !bytes.Equal(got, tt.want) {
				t.Fatalf("Encode() = %x, want %x", got, tt.want)
			}
			got, err := hub.DecodeMsg(tt.want)
			if err != nil {
				t.Fatalf("DecodeMsg: %v", err)
			}
			if reflect.TypeOf(got) != reflect.TypeOf(tt.m) || !bytes.Equal(got.Encode(), tt.want) {
				t.Fatalf("DecodeMsg = %#v, want %#v", got, tt.m)
			}
		})
	}
}

func TestDecodeMsgRejects(t *testing.T) {
	tests := []struct {
		name string
		in   []byte
	}{
		{"empty", nil},
		{"kind 0", []byte{0}},
		{"kind 6", []byte{6}},
		{"hello of the relay", []byte{1, 0, 1, 1}},
		{"hello replica above 32 bits", []byte{1, 0x80, 0x80, 0x80, 0x80, 0x10, 1, 1}},
		{"hello truncated", []byte{1, 3, 9}},
		{"hello non-minimal uvarint", []byte{1, 3, 0x89, 0x00, 4}},
		{"push ID 0", []byte{2, 0, 0}},
		{"push delta past the end", []byte{2, 1, 3, 0xaa}},
		{"push ack of ID 0", []byte{3, 0, 1}},
		{"update of epoch 0", []byte{4, 0, 1, 0, 0}},
		{"update full byte 2", []byte{4, 1, 1, 2, 0}},
		{"error code 0", []byte{5, 0, 0}},
		{"error code 8", []byte{5, 8, 0}},
		{"error without text", []byte{5, 1}},
		{"trailing byte", []byte{3, 1, 1, 0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if m, err := hub.DecodeMsg(tt.in); !errors.Is(err, codec.ErrCorrupt) || m != nil {
				t.Fatalf("DecodeMsg(%x) = %#v, %v; want nil and ErrCorrupt", tt.in, m, err)
			}
		})
	}
}

// A decoded Delta never aliases the frame: the server reuses read buffers.
func TestDecodeMsgCopiesDelta(t *testing.T) {
	for _, in := range [][]byte{{2, 1, 2, 0xaa, 0xbb}, {4, 1, 1, 0, 2, 0xaa, 0xbb}} {
		m, err := hub.DecodeMsg(in)
		if err != nil {
			t.Fatalf("DecodeMsg(%x): %v", in, err)
		}
		want := m.Encode()
		in[len(in)-1] = 0
		if !bytes.Equal(m.Encode(), want) {
			t.Fatalf("the decoded %v message aliases its input", m.Kind())
		}
	}
}

func TestNames(t *testing.T) {
	kinds := map[hub.MsgKind]string{
		hub.HelloMsg: "hello", hub.PushMsg: "push", hub.PushAckMsg: "push_ack", hub.UpdateMsg: "update",
		hub.ErrorMsg: "error", 0: "MsgKind(0)", 6: "MsgKind(6)",
	}
	for k, want := range kinds {
		if k.String() != want {
			t.Errorf("MsgKind %d String() = %q, want %q", uint8(k), k.String(), want)
		}
	}
	codes := map[hub.ErrCode]string{
		hub.Corrupt: "corrupt", hub.Forbidden: "forbidden", hub.PageGone: "page_gone", hub.TooLarge: "too_large",
		hub.Auth: "auth", hub.Internal: "internal", hub.Protocol: "protocol", 0: "ErrCode(0)", 8: "ErrCode(8)",
	}
	for c, want := range codes {
		if c.String() != want {
			t.Errorf("ErrCode %d String() = %q, want %q", uint8(c), c.String(), want)
		}
	}
	for c, want := range map[hub.ErrCode]uint8{hub.Corrupt: 1, hub.Forbidden: 2, hub.PageGone: 3, hub.TooLarge: 4, hub.Auth: 5, hub.Internal: 6, hub.Protocol: 7} {
		if uint8(c) != want {
			t.Errorf("%v = %d, want %d (tech.md §22.9 order)", c, uint8(c), want)
		}
	}
	if hub.MaxClockJump != 1<<32 {
		t.Errorf("MaxClockJump = %d, want 2^32", hub.MaxClockJump)
	}
}
