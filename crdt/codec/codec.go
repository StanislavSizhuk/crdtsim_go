package codec

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
)

// Version is the format version written as the second byte of every encoded
// state, right after its kind.
const Version uint8 = 1

// ErrCorrupt is wrapped by every decoding error: truncated, malformed or
// non-canonical input. Callers compare with errors.Is.
var ErrCorrupt = errors.New("corrupt encoding")

// SortedKeys returns the keys of m in ascending order. Encoders iterate maps
// through it so that map iteration order never reaches the output.
func SortedKeys[K cmp.Ordered, V any](m map[K]V) []K {
	return slices.Sorted(maps.Keys(m))
}

// Writer appends values in the canonical encoding. The zero value is ready to
// use.
type Writer struct {
	buf []byte
}

// Data returns the encoded bytes. The writer must not be used afterwards,
// because the result shares its buffer.
func (w *Writer) Data() []byte {
	return w.buf
}

// Header writes the two leading bytes of a state: its kind and Version.
func (w *Writer) Header(kind uint8) {
	w.buf = append(w.buf, kind, Version)
}

// Byte writes one raw byte, used for tags such as a message or op kind.
func (w *Writer) Byte(b byte) {
	w.buf = append(w.buf, b)
}

// Bool writes 1 for true and 0 for false.
func (w *Writer) Bool(b bool) {
	if b {
		w.buf = append(w.buf, 1)
	} else {
		w.buf = append(w.buf, 0)
	}
}

// Uvarint writes an unsigned integer in the minimal uvarint form.
func (w *Writer) Uvarint(x uint64) {
	w.buf = binary.AppendUvarint(w.buf, x)
}

// Varint writes a signed integer in the minimal zig-zag varint form.
func (w *Writer) Varint(x int64) {
	w.buf = binary.AppendVarint(w.buf, x)
}

// Count writes the number of elements of a collection that follows.
func (w *Writer) Count(n int) {
	w.Uvarint(uint64(n))
}

// Bytes writes b as a uvarint length followed by the data.
func (w *Writer) Bytes(b []byte) {
	w.Uvarint(uint64(len(b)))
	w.buf = append(w.buf, b...)
}

// Text writes s as a uvarint length followed by its bytes.
func (w *Writer) Text(s string) {
	w.Uvarint(uint64(len(s)))
	w.buf = append(w.buf, s...)
}

// Dot writes the replica and then the counter.
func (w *Writer) Dot(d clock.Dot) {
	w.Uvarint(uint64(d.Replica))
	w.Uvarint(d.Counter)
}

// Lamport writes the time and then the replica.
func (w *Writer) Lamport(t clock.Lamport) {
	w.Uvarint(t.Time)
	w.Uvarint(uint64(t.Replica))
}

// VersionVector writes the non-zero entries of v sorted by replica. Zero
// entries mean the same as missing ones, so they are dropped to keep equal
// vectors byte-identical.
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

// Reader decodes values written by Writer. The first error sticks: later
// reads return zero values, and Err and Finish report it. This keeps decoders
// free of an error check after every field.
//
// The Reader accepts only the canonical form, so whenever decoding succeeds,
// re-encoding the result reproduces the input bytes exactly.
type Reader struct {
	buf []byte
	off int
	err error
}

// NewReader returns a reader over b. The reader never retains b in returned
// values: Bytes and Text copy.
func NewReader(b []byte) *Reader {
	return &Reader{buf: b}
}

// Err returns the first decoding error, or nil.
func (r *Reader) Err() error {
	return r.err
}

// Len returns the number of unread bytes.
func (r *Reader) Len() int {
	return len(r.buf) - r.off
}

// Finish returns the first decoding error, or an error if unread bytes
// remain: trailing garbage would make two encodings decode to one value.
func (r *Reader) Finish() error {
	if r.err == nil && r.off != len(r.buf) {
		r.failf("%d trailing bytes", len(r.buf)-r.off)
	}
	return r.err
}

// Fail records a semantic decoding error found by the caller, such as an
// invalid field value, so that it sticks like a malformed-byte error.
func (r *Reader) Fail(format string, args ...any) {
	r.failf(format, args...)
}

func (r *Reader) failf(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf("codec: %s at offset %d: %w", fmt.Sprintf(format, args...), r.off, ErrCorrupt)
	}
}

// Header reads the two leading bytes of a state and checks that they are
// kind and Version.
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

// Byte reads one raw byte.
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

// Bool reads a byte that must be 0 or 1.
func (r *Reader) Bool() bool {
	b := r.Byte()
	if b > 1 {
		r.off--
		r.failf("bool byte %d", b)
		return false
	}
	return b == 1
}

// Uvarint reads an unsigned integer and rejects non-minimal forms, which
// would give one value two encodings.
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

// Varint reads a signed integer and rejects non-minimal forms.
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

// Count reads the number of elements of a collection. Every element takes at
// least minSize bytes, so a count that cannot fit in the unread input is
// rejected before the caller allocates for it.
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

// Bytes reads a length-prefixed byte string and returns a copy, so the
// decoded value does not alias the input.
func (r *Reader) Bytes() []byte {
	b := r.raw()
	if r.err != nil {
		return nil
	}
	return append([]byte{}, b...)
}

// Text reads a length-prefixed string.
func (r *Reader) Text() string {
	return string(r.raw())
}

// raw reads a length prefix and returns the data in place.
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

// ReplicaID reads a uvarint that must fit in a ReplicaID.
func (r *Reader) ReplicaID() clock.ReplicaID {
	x := r.Uvarint()
	if x > math.MaxUint32 {
		r.failf("replica ID %d overflows 32 bits", x)
		return 0
	}
	return clock.ReplicaID(x)
}

// Dot reads a dot written by Writer.Dot.
func (r *Reader) Dot() clock.Dot {
	rep := r.ReplicaID()
	return clock.Dot{Replica: rep, Counter: r.Uvarint()}
}

// Lamport reads a timestamp written by Writer.Lamport.
func (r *Reader) Lamport() clock.Lamport {
	t := r.Uvarint()
	return clock.Lamport{Time: t, Replica: r.ReplicaID()}
}

// VersionVector reads a vector written by Writer.VersionVector. Replicas must
// be strictly ascending and counters non-zero: anything else is a second
// encoding of some vector. The result is non-nil.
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
