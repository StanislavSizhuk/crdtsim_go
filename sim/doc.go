// Package sim is the single-threaded discrete-event simulator: model time, the
// event queue, the unreliable network, offline periods, partitions, topologies
// and run phases (tech.md §8).
//
// It knows replicas only through repl.Replica, so it is independent of the
// concrete CRDT types.
package sim
