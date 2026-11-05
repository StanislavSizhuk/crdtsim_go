package sim

import (
	"slices"
	"testing"

	"pgregory.net/rapid"
)

// pushed is the model of a queued event: its time and its push number.
type pushed struct {
	at int64
	id int
}

// The queue pops the earliest event, and among events with equal times the
// one pushed first (tech.md §8.1), however pushes and pops interleave.
func TestQueueOrder(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var q queue
		var pending []pushed // in push order
		for id := range rapid.IntRange(1, 200).Draw(t, "steps") {
			if len(pending) == 0 || rapid.Bool().Draw(t, "push") {
				// A narrow time range makes ties common.
				at := rapid.Int64Range(0, 5).Draw(t, "at")
				q.push(event{at: at, op: id})
				pending = append(pending, pushed{at: at, id: id})
			} else {
				pending = popAndCheck(t, &q, pending)
			}
			if q.len() != len(pending) {
				t.Fatalf("queue holds %d events, want %d", q.len(), len(pending))
			}
		}
		for len(pending) > 0 {
			pending = popAndCheck(t, &q, pending)
		}
	})
}

// popAndCheck pops one event, checks that it is the first pushed of the
// earliest pending ones and returns pending without it.
func popAndCheck(t *rapid.T, q *queue, pending []pushed) []pushed {
	want := 0
	for i, p := range pending {
		if p.at < pending[want].at {
			want = i
		}
	}
	ev := q.pop()
	if w := pending[want]; ev.at != w.at || ev.op != w.id {
		t.Fatalf("popped event %d at %d, want event %d at %d", ev.op, ev.at, w.id, w.at)
	}
	return slices.Delete(pending, want, want+1)
}
