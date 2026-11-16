package clock_test

import (
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
)

func genLamport() *rapid.Generator[clock.Lamport] {
	return rapid.Custom(func(t *rapid.T) clock.Lamport {
		return clock.Lamport{
			// Small ranges make equal times, the tie-break case, frequent.
			Time:    rapid.Uint64Range(0, 4).Draw(t, "time"),
			Replica: clock.ReplicaID(rapid.Uint32Range(0, 3).Draw(t, "replica")),
		}
	})
}

func TestLamportLessExamples(t *testing.T) {
	tests := []struct {
		name string
		a, b clock.Lamport
		want bool
	}{
		{"smaller time", clock.Lamport{Time: 1, Replica: 9}, clock.Lamport{Time: 2, Replica: 1}, true},
		{"larger time", clock.Lamport{Time: 3, Replica: 1}, clock.Lamport{Time: 2, Replica: 9}, false},
		{"equal time, smaller replica", clock.Lamport{Time: 5, Replica: 1}, clock.Lamport{Time: 5, Replica: 2}, true},
		{"equal time, larger replica", clock.Lamport{Time: 5, Replica: 2}, clock.Lamport{Time: 5, Replica: 1}, false},
		{"equal", clock.Lamport{Time: 5, Replica: 2}, clock.Lamport{Time: 5, Replica: 2}, false},
		{"zero is below everything", clock.Lamport{}, clock.Lamport{Time: 0, Replica: 1}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.a.Less(tt.b); got != tt.want {
				t.Errorf("%v.Less(%v) = %v, want %v", tt.a, tt.b, got, tt.want)
			}
		})
	}
}

// Less is a strict total order: exactly one of a<b, b<a, a==b, and it is
// transitive. LWW and RGA rely on this to break every tie the same way.
func TestLamportLessIsStrictTotalOrder(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a, b, c := genLamport().Draw(t, "a"), genLamport().Draw(t, "b"), genLamport().Draw(t, "c")
		n := 0
		for _, holds := range []bool{a.Less(b), b.Less(a), a == b} {
			if holds {
				n++
			}
		}
		if n != 1 {
			t.Fatalf("trichotomy fails for %v, %v", a, b)
		}
		if a.Less(b) && b.Less(c) && !a.Less(c) {
			t.Fatalf("transitivity fails for %v < %v < %v", a, b, c)
		}
	})
}

func TestLamportIsZero(t *testing.T) {
	if !(clock.Lamport{}).IsZero() {
		t.Error("zero Lamport is not IsZero")
	}
	for _, l := range []clock.Lamport{{Time: 1}, {Replica: 1}} {
		if l.IsZero() {
			t.Errorf("%v.IsZero() = true", l)
		}
	}
}

func TestLamportClockTick(t *testing.T) {
	c := clock.NewLamportClock(7)
	prev := clock.Lamport{}
	for range 5 {
		ts := c.Tick()
		if ts.Replica != 7 {
			t.Fatalf("Tick() replica = %d, want 7", ts.Replica)
		}
		if !prev.Less(ts) || ts.Time != prev.Time+1 {
			t.Fatalf("Tick() = %v after %v, want time + 1", ts, prev)
		}
		prev = ts
	}
}

// After observing remote time t, the next local event is later than t, and
// Observe never moves the clock back.
func TestLamportClockObserve(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		c := clock.NewLamportClock(1)
		var last uint64
		steps := rapid.SliceOfN(rapid.Uint64Range(0, 50), 1, 20).Draw(t, "observed")
		for i, obs := range steps {
			c.Observe(obs)
			if rapid.Bool().Draw(t, "tick") || i == len(steps)-1 {
				ts := c.Tick()
				if ts.Time <= obs || ts.Time <= last {
					t.Fatalf("Tick() = %d after Observe(%d) and previous tick %d", ts.Time, obs, last)
				}
				last = ts.Time
			}
		}
	})
}

// Time is the largest of the ticks and observed times so far, so a fresh
// clock that observes it continues exactly where the saved one stopped
// (tech.md §22.9, Client.Save).
func TestLamportClockTime(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		c := clock.NewLamportClock(3)
		var want uint64
		if c.Time() != 0 {
			t.Fatalf("Time() of a new clock = %d", c.Time())
		}
		for range rapid.IntRange(0, 20).Draw(t, "steps") {
			if rapid.Bool().Draw(t, "tick") {
				want = c.Tick().Time
			} else {
				obs := rapid.Uint64Range(0, 50).Draw(t, "observed")
				c.Observe(obs)
				want = max(want, obs)
			}
			if c.Time() != want {
				t.Fatalf("Time() = %d, want %d", c.Time(), want)
			}
		}
		restored := clock.NewLamportClock(3)
		restored.Observe(c.Time())
		if a, b := c.Tick(), restored.Tick(); a != b {
			t.Fatalf("restored clock ticks %v, the original %v", b, a)
		}
	})
}
