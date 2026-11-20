package clock

type ReplicaID uint32

type Dot struct {
	Replica ReplicaID
	Counter uint64
}

type Lamport struct {
	Time    uint64
	Replica ReplicaID
}

func (a Lamport) Less(b Lamport) bool {
	if a.Time != b.Time {
		return a.Time < b.Time
	}
	return a.Replica < b.Replica
}

func (a Lamport) IsZero() bool {
	return a == Lamport{}
}

type LamportClock struct {
	time    uint64
	replica ReplicaID
}

func NewLamportClock(r ReplicaID) *LamportClock {
	return &LamportClock{replica: r}
}

func (c *LamportClock) Tick() Lamport {
	c.time++
	return Lamport{Time: c.time, Replica: c.replica}
}

func (c *LamportClock) Observe(t uint64) {
	c.time = max(c.time, t)
}

func (c *LamportClock) Time() uint64 {
	return c.time
}
