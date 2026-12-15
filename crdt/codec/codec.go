package codec

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
)

const Version uint8 = 1

var ErrCorrupt = errors.New("corrupt encoding")

// SortedKeys is how encoders walk maps, so map order never reaches the
// output.
func SortedKeys[K cmp.Ordered, V any](m map[K]V) []K {
	return slices.Sorted(maps.Keys(m))
}

type Writer struct {
	buf []byte
}

// Data shares the writer's buffer, so the writer must not be used
// afterwards.
func (w *Writer) Data() []byte {
	return w.buf
}

func (w *Writer) Header(kind uint8) {
	w.buf = append(w.buf, kind, Version)
}

func (w *Writer) Byte(b byte) {
	w.buf = append(w.buf, b)
}

func (w *Writer) Bool(b bool) {
	if b {
		w.buf = append(w.buf, 1)
	} else {
		w.buf = append(w.buf, 0)
	}
}

func (w *Writer) Uvarint(x uint64) {
	w.buf = binary.AppendUvarint(w.buf, x)
}

func (w *Writer) Varint(x int64) {
	w.buf = binary.AppendVarint(w.buf, x)
}

func (w *Writer) Count(n int) {
	w.Uvarint(uint64(n))
}

func (w *Writer) Bytes(b []byte) {
	w.Uvarint(uint64(len(b)))
	w.buf = append(w.buf, b...)
}

func (w *Writer) Text(s string) {
	w.Uvarint(uint64(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *Writer) Dot(d clock.Dot) {
	w.Uvarint(uint64(d.Replica))
	w.Uvarint(d.Counter)
}

func (w *Writer) Lamport(t clock.Lamport) {
	w.Uvarint(t.Time)
	w.Uvarint(uint64(t.Replica))
}

// VersionVector skips zero entries, so equal vectors encode to equal bytes.
func (w *Writer) VersionVector(v clock.VersionVector) {
	n := 0
	for _, c := range v {
		if c > 0 {
			n++
		}
	}
	w.Count(n)
	for _, r := range SortedKeys(v) {
		if c := v[r]; c > 0 {
			w.Uvarint(uint64(r))
			w.Uvarint(c)
		}
	}
}

// Reader keeps the first error: later reads return zero values, so a decoder
// checks Err once at the end.
type Reader struct {
	buf []byte
	off int
	err error
}

func NewReader(b []byte) *Reader {
	return &Reader{buf: b}
}

func (r *Reader) Err() error {
	return r.err
}

func (r *Reader) Len() int {
	return len(r.buf) - r.off
}

// Finish also fails on unread bytes: trailing garbage would give one value
// two encodings.
func (r *Reader) Finish() error {
	if r.err == nil && r.off != len(r.buf) {
		r.failf("%d trailing bytes", len(r.buf)-r.off)
	}
	return r.err
}

func (r *Reader) Fail(format string, args ...any) {
	r.failf(format, args...)
}

func (r *Reader) failf(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf("codec: %s at offset %d: %w", fmt.Sprintf(format, args...), r.off, ErrCorrupt)
	}
}

func (r *Reader) Header(kind uint8) {
	k, v := r.Byte(), r.Byte()
	if r.err != nil {
		return
	}
	if k != kind {
		r.failf("kind %d, want %d", k, kind)
	} else if v != Version {
		r.failf("format version %d, want %d", v, Version)
	}
}

func (r *Reader) Byte() byte {
	if r.err != nil {
		return 0
	}
	if r.off >= len(r.buf) {
		r.failf("unexpected end of input")
		return 0
	}
	b := r.buf[r.off]
	r.off++
	return b
}

func (r *Reader) Bool() bool {
	b := r.Byte()
	if b > 1 {
		r.off--
		r.failf("bool byte %d", b)
		return false
	}
	return b == 1
}

// Uvarint rejects non-minimal forms, which would give one value two
// encodings.
func (r *Reader) Uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	x, n := binary.Uvarint(r.buf[r.off:])
	switch {
	case n == 0:
		r.failf("unexpected end of input in uvarint")
		return 0
	case n < 0:
		r.failf("uvarint overflows 64 bits")
		return 0
	case n != uvarintLen(x):
		r.failf("non-minimal uvarint")
		return 0
	}
	r.off += n
	return x
}

func (r *Reader) Varint() int64 {
	if r.err != nil {
		return 0
	}
	x, n := binary.Varint(r.buf[r.off:])
	switch {
	case n == 0:
		r.failf("unexpected end of input in varint")
		return 0
	case n < 0:
		r.failf("varint overflows 64 bits")
		return 0
	case n != varintLen(x):
		r.failf("non-minimal varint")
		return 0
	}
	r.off += n
	return x
}

// Count rejects a count that cannot fit in the unread input, before the
// caller allocates for it.
func (r *Reader) Count(minSize int) int {
	n := r.Uvarint()
	if r.err != nil {
		return 0
	}
	if n > uint64(r.Len()/max(minSize, 1)) {
		r.failf("count %d exceeds the remaining input", n)
		return 0
	}
	return int(n)
}

func (r *Reader) Bytes() []byte {
	b := r.raw()
	if r.err != nil {
		return nil
	}
	return append([]byte{}, b...)
}

func (r *Reader) Text() string {
	return string(r.raw())
}

func (r *Reader) raw() []byte {
	n := r.Uvarint()
	if r.err != nil {
		return nil
	}
	if n > uint64(r.Len()) {
		r.failf("length %d exceeds the remaining input", n)
		return nil
	}
	b := r.buf[r.off : r.off+int(n)]
	r.off += int(n)
	return b
}

func (r *Reader) ReplicaID() clock.ReplicaID {
	x := r.Uvarint()
	if x > math.MaxUint32 {
		r.failf("replica ID %d overflows 32 bits", x)
		return 0
	}
	return clock.ReplicaID(x)
}

func (r *Reader) Dot() clock.Dot {
	rep := r.ReplicaID()
	return clock.Dot{Replica: rep, Counter: r.Uvarint()}
}

func (r *Reader) Lamport() clock.Lamport {
	t := r.Uvarint()
	return clock.Lamport{Time: t, Replica: r.ReplicaID()}
}

func (r *Reader) VersionVector() clock.VersionVector {
	n := r.Count(2)
	v := make(clock.VersionVector, n)
	var prev clock.ReplicaID
	for i := range n {
		rep := r.ReplicaID()
		c := r.Uvarint()
		if r.err != nil {
			return clock.VersionVector{}
		}
		if i > 0 && rep <= prev {
			r.failf("version vector replicas not strictly ascending")
			return clock.VersionVector{}
		}
		if c == 0 {
			r.failf("version vector entry of replica %d is zero", rep)
			return clock.VersionVector{}
		}
		v[rep] = c
		prev = rep
	}
	return v
}

func uvarintLen(x uint64) int {
	var tmp [binary.MaxVarintLen64]byte
	return binary.PutUvarint(tmp[:], x)
}

func varintLen(x int64) int {
	var tmp [binary.MaxVarintLen64]byte
	return binary.PutVarint(tmp[:], x)
}
