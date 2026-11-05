// Package repl defines the Replica interface the simulator talks to, the wire
// messages, the replica factory and the convergence oracle (tech.md §6).
//
// Replicas exchange only encoded bytes and never share pointers (D8).
package repl
