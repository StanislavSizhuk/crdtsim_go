package clock

// ReplicaID identifies a replica. 0 is reserved for the relay.
type ReplicaID uint32

// Dot uniquely identifies one event of one replica.
type Dot struct {
	Replica ReplicaID
	// Counter starts at 1 and has no gaps per replica, so a version vector
	// entry summarizes every dot of that replica up to it.
	Counter uint64
}

// Lamport is a totally ordered logical timestamp. (Time, Replica) is unique
// because every replica ticks its clock on every local event.
type Lamport struct {
	Time    uint64
	Replica ReplicaID
}

// Less orders timestamps by Time, then by Replica. Concurrent events with
// equal Time are thus resolved by replica ID, never by wall-clock time.
func (a Lamport) Less(b Lamport) bool {
	if a.Time != b.Time {
		return a.Time < b.Time
	}
	return a.Replica < b.Replica
}

// IsZero reports whether a is the zero timestamp, which types use as bottom
// ("unset" register, list head).
func (a Lamport) IsZero() bool {
	return a == Lamport{}
}

// LamportClock is the logical clock of one replica.
type LamportClock struct {
	time    uint64
	replica ReplicaID
}

// NewLamportClock returns a clock of replica r at time 0.
func NewLamportClock(r ReplicaID) *LamportClock {
	return &LamportClock{replica: r}
}

// Tick advances the clock for a local event and returns the event's
// timestamp, which is larger than every timestamp observed so far.
func (c *LamportClock) Tick() Lamport {
	c.time++
	return Lamport{Time: c.time, Replica: c.replica}
}

// Observe moves the clock past a remote time t, so the next Tick is larger
// than every timestamp merged into the replica.
func (c *LamportClock) Observe(t uint64) {
	c.time = max(c.time, t)
}

// Time returns the current time of the clock, the largest of its ticks and
// observed times. A replica that persists itself stores it and restores it
// with Observe on a fresh clock (tech.md §22.9).
func (c *LamportClock) Time() uint64 {
	return c.time
}
