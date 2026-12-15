package sim

import (
	"container/heap"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
)

type eventKind uint8

const (
	evOp eventKind = iota + 1
	evTimer
	evDeliver
	evSample
	evConn
	evPartition
)

type connChange uint8

const (
	flapToggle connChange = iota + 1
	longStart
	longEnd
)

type event struct {
	at      int64
	seq     uint64
	kind    eventKind
	op      int
	node    int
	from    clock.ReplicaID
	payload []byte
	conn    connChange
	part    int
}

// queue pops by (at, seq), seq being the push order, so equal times pop in
// push order and a run never depends on heap internals.
type queue struct {
	events eventHeap
	seq    uint64
}

func (q *queue) push(ev event) {
	ev.seq = q.seq
	q.seq++
	heap.Push(&q.events, ev)
}

func (q *queue) pop() event {
	return heap.Pop(&q.events).(event)
}

func (q *queue) len() int {
	return len(q.events)
}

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
