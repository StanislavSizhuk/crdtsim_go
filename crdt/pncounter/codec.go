package pncounter

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// Encoding of State: kind, version, then P and N, each as a version vector
// (count, then replica and value pairs sorted by replica, values non-zero).

// MarshalBinary encodes s canonically. It never fails.
func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindPNCounter))
	w.VersionVector(s.p)
	w.VersionVector(s.n)
	return w.Data(), nil
}

// UnmarshalBinary replaces s with the decoded state. Only the canonical
// encoding is accepted; on error s is unchanged.
func (s *State) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindPNCounter))
	p := r.VersionVector()
	n := r.VersionVector()
	if err := r.Finish(); err != nil {
		return fmt.Errorf("pncounter: decode state: %w", err)
	}
	s.p, s.n = p, n
	return nil
}
