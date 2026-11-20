package clock

type VersionVector map[ReplicaID]uint64

type Order int

const (
	Equal Order = iota
	Before
	After
	Concurrent
)

func (v VersionVector) Get(r ReplicaID) uint64 {
	return v[r]
}

func (v VersionVector) Contains(d Dot) bool {
	return d.Counter <= v[d.Replica]
}

func (v VersionVector) Merge(o VersionVector) {
	for r, n := range o {
		if n > v[r] {
			v[r] = n
		}
	}
}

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

func (v VersionVector) Clone() VersionVector {
	c := make(VersionVector, len(v))
	for r, n := range v {
		c[r] = n
	}
	return c
}
