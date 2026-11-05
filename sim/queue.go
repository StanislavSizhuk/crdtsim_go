package sim

import (
	"container/heap"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
)

// eventKind is the kind of a simulator event (tech.md §8.1).
type eventKind uint8

// Event kinds.
const (
	evOp        eventKind = iota + 1 // the next op of the trace
	evTimer                          // an anti-entropy round of one device
	evDeliver                        // a message reaches its receiver
	evSample                         // metric sample and convergence check
	evConn                           // a device goes offline or comes back
	evPartition                      // a partition starts or ends
)

// connChange is what an evConn changes (tech.md §8.3).
type connChange uint8

// Connection changes.
const (
	flapToggle connChange = iota + 1 // a flap period ends: online ↔ offline
	longStart                        // the long-offline period starts
	longEnd                          // the long-offline period ends
)

type event struct {
	at      int64
	seq     uint64 // set by queue.push
	kind    eventKind
	op      int             // evOp: index into the trace
	node    int             // evTimer, evDeliver, evConn: index of the target device
	from    clock.ReplicaID // evDeliver
	payload []byte          // evDeliver
	conn    connChange      // evConn
	part    int             // evPartition: index of the partition that starts; -1 when one ends
}

// queue is the event queue of a run: a min-heap by (at, seq), where seq
// numbers the pushes. Events with equal times therefore pop in push order,
// so a run depends only on its inputs and never on heap internals
// (tech.md §8.1).
type queue struct {
	events eventHeap
	seq    uint64
}

func (q *queue) push(ev event) {
	ev.seq = q.seq
	q.seq++
	heap.Push(&q.events, ev)
}

// pop removes and returns the earliest event; the queue must not be empty.
func (q *queue) pop() event {
	return heap.Pop(&q.events).(event)
}

func (q *queue) len() int {
	return len(q.events)
}

// eventHeap implements heap.Interface; only queue touches it.
type eventHeap []event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(event)) }
func (h *eventHeap) Pop() any {
	old := *h
	ev := old[len(old)-1]
	*h = old[:len(old)-1]
	return ev
}
