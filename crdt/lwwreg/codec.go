package lwwreg

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// Encoding of State: kind, version, the timestamp as a Lamport, then the
// value as length-prefixed bytes. Time 0 appears only in the unset register:
// zero timestamp and empty value.

// MarshalBinary encodes s canonically. It never fails.
func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindLWWRegister))
	w.Lamport(s.ts)
	w.Bytes(s.value)
	return w.Data(), nil
}

// UnmarshalBinary replaces s with the decoded state. Only the canonical
// encoding is accepted; on error s is unchanged.
func (s *State) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindLWWRegister))
	ts := r.Lamport()
	value := r.Bytes()
	if r.Err() == nil && ts.Time == 0 && (ts.Replica != 0 || len(value) > 0) {
		r.Fail("time 0 outside the unset register")
	}
	if err := r.Finish(); err != nil {
		return fmt.Errorf("lwwreg: decode state: %w", err)
	}
	s.value, s.ts = value, ts
	return nil
}
