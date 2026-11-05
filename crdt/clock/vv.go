package clock

// VersionVector maps a replica to the number of its events seen. A missing
// entry and an entry of 0 mean the same: no events of that replica.
type VersionVector map[ReplicaID]uint64

// Order is the result of comparing two version vectors in the causal
// (pointwise) partial order.
type Order int

// The four outcomes of VersionVector.Compare.
const (
	// Equal: both vectors have seen the same events.
	Equal Order = iota
	// Before: the receiver has seen a strict subset of the other's events.
	Before
	// After: the receiver has seen a strict superset of the other's events.
	After
	// Concurrent: each vector has seen an event the other has not.
	Concurrent
)

// Get returns the number of events of replica r seen by v.
func (v VersionVector) Get(r ReplicaID) uint64 {
	return v[r]
}

// Contains reports whether v has seen the event d. Dots have no gaps per
// replica, so one counter per replica covers all its earlier dots.
func (v VersionVector) Contains(d Dot) bool {
	return d.Counter <= v[d.Replica]
}

// Merge sets v to the pointwise maximum of v and o, in place. Zero entries of
// o are skipped, so Merge never adds a zero entry. v must be non-nil unless o
// has no non-zero entries.
func (v VersionVector) Merge(o VersionVector) {
	for r, n := range o {
		if n > v[r] {
			v[r] = n
		}
	}
}

// Compare returns the causal order of v relative to o. Missing entries count
// as 0, so a vector with explicit zero entries equals one without them.
func (v VersionVector) Compare(o VersionVector) Order {
	var less, greater bool
	for r, n := range v {
		switch m := o[r]; {
		case n < m:
			less = true
		case n > m:
			greater = true
		}
	}
	for r, m := range o {
		if _, ok := v[r]; !ok && m > 0 {
			less = true
		}
	}
	switch {
	case less && greater:
		return Concurrent
	case less:
		return Before
	case greater:
		return After
	default:
		return Equal
	}
}

// Clone returns a deep copy of v. The copy is non-nil even if v is nil, so it
// can always be merged into.
func (v VersionVector) Clone() VersionVector {
	c := make(VersionVector, len(v))
	for r, n := range v {
		c[r] = n
	}
	return c
}
