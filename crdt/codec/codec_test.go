package codec_test

import (
	"bytes"
	"errors"
	"maps"
	"math"
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// field is one value of any encodable shape; a random sequence of fields is
// the input of the roundtrip property.
type field struct {
	kind int
	u    uint64
	i    int64
	b    []byte
	s    string
	flag bool
	d    clock.Dot
	l    clock.Lamport
	v    clock.VersionVector
}

const (
	kUvarint = iota
	kVarint
	kBytes
	kText
	kBool
	kByte
	kDot
	kLamport
	kVV
	kCount
	kHeader
	numKinds
)

func genReplica() *rapid.Generator[clock.ReplicaID] {
	return rapid.Custom(func(t *rapid.T) clock.ReplicaID {
		return clock.ReplicaID(rapid.Uint32().Draw(t, "replica"))
	})
}

func genVV() *rapid.Generator[clock.VersionVector] {
	return rapid.Custom(func(t *rapid.T) clock.VersionVector {
		m := rapid.MapOfN(rapid.Uint32(), rapid.Uint64(), 0, 6).Draw(t, "entries")
		v := clock.VersionVector{}
		for r, c := range m {
			v[clock.ReplicaID(r)] = c
		}
		return v
	})
}

func genField() *rapid.Generator[field] {
	return rapid.Custom(func(t *rapid.T) field {
		f := field{kind: rapid.IntRange(0, numKinds-1).Draw(t, "kind")}
		switch f.kind {
		case kUvarint, kCount:
			f.u = rapid.Uint64().Draw(t, "u")
		case kVarint:
			f.i = rapid.Int64().Draw(t, "i")
		case kBytes:
			f.b = rapid.SliceOfN(rapid.Byte(), 0, 40).Draw(t, "b")
		case kText:
			f.s = rapid.String().Draw(t, "s")
		case kBool:
			f.flag = rapid.Bool().Draw(t, "flag")
		case kByte, kHeader:
			f.u = uint64(rapid.Byte().Draw(t, "byte"))
		case kDot:
			f.d = clock.Dot{Replica: genReplica().Draw(t, "r"), Counter: rapid.Uint64().Draw(t, "c")}
		case kLamport:
			f.l = clock.Lamport{Time: rapid.Uint64().Draw(t, "time"), Replica: genReplica().Draw(t, "r")}
		case kVV:
			f.v = genVV().Draw(t, "vv")
		}
		return f
	})
}

func write(w *codec.Writer, f field) {
	switch f.kind {
	case kUvarint:
		w.Uvarint(f.u)
	case kCount:
		// Count needs elements after it to be readable; zero needs none.
		w.Count(0)
	case kVarint:
		w.Varint(f.i)
	case kBytes:
		w.Bytes(f.b)
	case kText:
		w.Text(f.s)
	case kBool:
		w.Bool(f.flag)
	case kByte:
		w.Byte(byte(f.u))
	case kHeader:
		w.Header(uint8(f.u))
	case kDot:
		w.Dot(f.d)
	case kLamport:
		w.Lamport(f.l)
	case kVV:
		w.VersionVector(f.v)
	}
}

// read decodes one field of the given shape and reports whether it equals
// want. Vectors compare by their non-zero entries: zero entries are not
// encoded, by design.
func readEqual(r *codec.Reader, want field) bool {
	switch want.kind {
	case kUvarint:
		return r.Uvarint() == want.u
	case kCount:
		return r.Count(1) == 0
	case kVarint:
		return r.Varint() == want.i
	case kBytes:
		return bytes.Equal(r.Bytes(), want.b)
	case kText:
		return r.Text() == want.s
	case kBool:
		return r.Bool() == want.flag
	case kByte:
		return r.Byte() == byte(want.u)
	case kHeader:
		r.Header(uint8(want.u))
		return r.Err() == nil
	case kDot:
		return r.Dot() == want.d
	case kLamport:
		return r.Lamport() == want.l
	case kVV:
		return maps.Equal(r.VersionVector(), nonZero(want.v))
	}
	return false
}

func nonZero(v clock.VersionVector) clock.VersionVector {
	m := clock.VersionVector{}
	for r, c := range v {
		if c > 0 {
			m[r] = c
		}
	}
	return m
}

// T7 for the codec: Decode(Encode(x)) == x for every sequence of values.
func TestRoundtrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		fields := rapid.SliceOfN(genField(), 0, 12).Draw(t, "fields")
		var w codec.Writer
		for _, f := range fields {
			write(&w, f)
		}
		r := codec.NewReader(w.Data())
		for i, f := range fields {
			if !readEqual(r, f) {
				t.Fatalf("field %d (kind %d) did not roundtrip; err = %v", i, f.kind, r.Err())
			}
		}
		if err := r.Finish(); err != nil {
			t.Fatalf("Finish() = %v", err)
		}
	})
}

// Canonical form for vectors: equal vectors (same events) encode to equal
// bytes, whatever the insertion order and zero entries; different ones do not.
func TestVVEncodingIsCanonical(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := genVV().Draw(t, "a")
		// b holds the same events, inserted in a random order, with extra zeros.
		keys := slices.Collect(maps.Keys(a))
		slices.Sort(keys)
		keys = rapid.Permutation(keys).Draw(t, "order")
		b := clock.VersionVector{}
		for _, r := range keys {
			b[r] = a[r]
		}
		for _, r := range rapid.SliceOfN(genReplica(), 0, 3).Draw(t, "zeros") {
			if b[r] == 0 {
				b[r] = 0
			}
		}
		if ea, eb := encVV(a), encVV(b); !bytes.Equal(ea, eb) {
			t.Fatalf("equal vectors %v and %v encode to %x and %x", a, b, ea, eb)
		}
		c := genVV().Draw(t, "c")
		if same, eq := maps.Equal(nonZero(a), nonZero(c)), bytes.Equal(encVV(a), encVV(c)); same != eq {
			t.Fatalf("vectors %v, %v: equal = %v but equal bytes = %v", a, c, same, eq)
		}
	})
}

func encVV(v clock.VersionVector) []byte {
	var w codec.Writer
	w.VersionVector(v)
	return w.Data()
}

func TestSortedKeys(t *testing.T) {
	m := map[string]int{"b": 1, "a": 2, "c": 3, "": 4}
	if got, want := codec.SortedKeys(m), []string{"", "a", "b", "c"}; !slices.Equal(got, want) {
		t.Errorf("SortedKeys = %q, want %q", got, want)
	}
}

func TestBytesDoNotAliasInput(t *testing.T) {
	var w codec.Writer
	w.Bytes([]byte("abc"))
	in := w.Data()
	got := codec.NewReader(in).Bytes()
	in[1] = 'X'
	if string(got) != "abc" {
		t.Fatalf("decoded bytes changed with the input: %q", got)
	}
}

// Corrupt or non-canonical input is an ErrCorrupt error, never a panic and
// never a silently accepted second encoding.
func TestRejectsCorruptInput(t *testing.T) {
	maxU64 := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}
	tests := []struct {
		name string
		in   []byte
		read func(r *codec.Reader)
	}{
		{"empty uvarint", nil, func(r *codec.Reader) { r.Uvarint() }},
		{"truncated uvarint", []byte{0x80}, func(r *codec.Reader) { r.Uvarint() }},
		{"non-minimal uvarint", []byte{0x80, 0x00}, func(r *codec.Reader) { r.Uvarint() }},
		{"non-minimal uvarint 1", []byte{0x81, 0x00}, func(r *codec.Reader) { r.Uvarint() }},
		{"uvarint overflow", []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}, func(r *codec.Reader) { r.Uvarint() }},
		{"non-minimal varint", []byte{0x82, 0x00}, func(r *codec.Reader) { r.Varint() }},
		{"truncated varint", []byte{0x80}, func(r *codec.Reader) { r.Varint() }},
		{"bool 2", []byte{2}, func(r *codec.Reader) { r.Bool() }},
		{"empty byte", nil, func(r *codec.Reader) { r.Byte() }},
		{"bytes longer than input", []byte{5, 'a', 'b'}, func(r *codec.Reader) { r.Bytes() }},
		{"huge bytes length", maxU64, func(r *codec.Reader) { r.Bytes() }},
		{"text longer than input", []byte{2, 'a'}, func(r *codec.Reader) { r.Text() }},
		{"count beyond input", []byte{3, 0, 0}, func(r *codec.Reader) { r.Count(1) }},
		{"huge count", maxU64, func(r *codec.Reader) { r.Count(1) }},
		{"replica overflows 32 bits", []byte{0x80, 0x80, 0x80, 0x80, 0x10, 1}, func(r *codec.Reader) { r.Dot() }},
		{"lamport replica overflows", []byte{1, 0x80, 0x80, 0x80, 0x80, 0x10}, func(r *codec.Reader) { r.Lamport() }},
		{"vv replicas unsorted", []byte{2, 2, 1, 1, 1}, func(r *codec.Reader) { r.VersionVector() }},
		{"vv duplicate replica", []byte{2, 1, 1, 1, 2}, func(r *codec.Reader) { r.VersionVector() }},
		{"vv zero counter", []byte{1, 1, 0}, func(r *codec.Reader) { r.VersionVector() }},
		{"vv truncated", []byte{2, 1, 1}, func(r *codec.Reader) { r.VersionVector() }},
		{"header wrong kind", []byte{2, codec.Version}, func(r *codec.Reader) { r.Header(1) }},
		{"header wrong version", []byte{1, codec.Version + 1}, func(r *codec.Reader) { r.Header(1) }},
		{"header truncated", []byte{1}, func(r *codec.Reader) { r.Header(1) }},
		{"trailing bytes", []byte{1, 0}, func(r *codec.Reader) { r.Uvarint() }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := codec.NewReader(tt.in)
			tt.read(r)
			if err := r.Finish(); !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("Finish() = %v, want ErrCorrupt", err)
			}
		})
	}
}

// The first error sticks: later reads return zero values and keep it.
func TestErrorSticks(t *testing.T) {
	r := codec.NewReader([]byte{0x80, 0x00, 5})
	r.Uvarint()
	first := r.Err()
	if first == nil {
		t.Fatal("non-minimal uvarint accepted")
	}
	if got := r.Uvarint(); got != 0 {
		t.Errorf("read after error = %d, want 0", got)
	}
	r.Fail("another problem")
	if r.Err() != first || r.Finish() != first {
		t.Errorf("error changed from %v to %v", first, r.Err())
	}
}

func TestFailWrapsErrCorrupt(t *testing.T) {
	r := codec.NewReader(nil)
	r.Fail("value %d out of range", 7)
	if !errors.Is(r.Err(), codec.ErrCorrupt) {
		t.Fatalf("Fail error = %v, want ErrCorrupt", r.Err())
	}
}

func TestLimits(t *testing.T) {
	var w codec.Writer
	w.Uvarint(math.MaxUint64)
	w.Varint(math.MinInt64)
	w.Varint(math.MaxInt64)
	w.Dot(clock.Dot{Replica: math.MaxUint32, Counter: math.MaxUint64})
	r := codec.NewReader(w.Data())
	if r.Uvarint() != math.MaxUint64 || r.Varint() != math.MinInt64 || r.Varint() != math.MaxInt64 ||
		r.Dot() != (clock.Dot{Replica: math.MaxUint32, Counter: math.MaxUint64}) {
		t.Fatal("limit values did not roundtrip")
	}
	if err := r.Finish(); err != nil {
		t.Fatal(err)
	}
}

// T8 for the codec: any input decodes to values or an ErrCorrupt error, never
// a panic. When decoding succeeds, re-encoding the values reproduces the
// consumed bytes exactly, which is the canonical-form guarantee.
func FuzzReader(f *testing.F) {
	var w codec.Writer
	w.Header(1)
	w.Uvarint(300)
	w.Varint(-5)
	w.Bytes([]byte{1, 2, 3})
	w.Text("héllo")
	w.Bool(true)
	w.Dot(clock.Dot{Replica: 2, Counter: 9})
	w.Lamport(clock.Lamport{Time: 4, Replica: 1})
	w.VersionVector(clock.VersionVector{1: 3, 7: 1})
	f.Add([]byte{kHeader, kUvarint, kVarint, kBytes, kText, kBool, kDot, kLamport, kVV}, w.Data())
	f.Add([]byte{kUvarint}, []byte{0x80, 0x00})
	f.Add([]byte{kVV}, []byte{2, 2, 1, 1, 1})
	f.Add([]byte{kCount, kByte, kByte}, []byte{2, 0, 0})
	f.Add([]byte{kBytes}, []byte{0xff, 0xff, 0xff, 0xff, 0x0f})

	f.Fuzz(func(t *testing.T, prog, data []byte) {
		r := codec.NewReader(data)
		var out codec.Writer
		for _, op := range prog {
			switch int(op) % numKinds {
			case kUvarint:
				out.Uvarint(r.Uvarint())
			case kVarint:
				out.Varint(r.Varint())
			case kBytes:
				out.Bytes(r.Bytes())
			case kText:
				out.Text(r.Text())
			case kBool:
				out.Bool(r.Bool())
			case kByte:
				out.Byte(r.Byte())
			case kDot:
				out.Dot(r.Dot())
			case kLamport:
				out.Lamport(r.Lamport())
			case kVV:
				out.VersionVector(r.VersionVector())
			case kCount:
				out.Count(r.Count(1))
			case kHeader:
				r.Header(1)
				out.Header(1)
			}
			if r.Err() != nil {
				break
			}
		}
		if err := r.Err(); err != nil {
			if !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("error %v does not wrap ErrCorrupt", err)
			}
			return
		}
		consumed := data[:len(data)-r.Len()]
		if !bytes.Equal(out.Data(), consumed) {
			t.Fatalf("decoded input %x re-encodes to %x", consumed, out.Data())
		}
	})
}
