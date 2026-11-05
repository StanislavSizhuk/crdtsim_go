// Package crdt defines the interfaces shared by all CRDT types: Lattice for
// state-based types, OpCRDT for op-based types, and the Viewer, Clocked and
// Measurable capabilities (tech.md §5.3).
//
// The crdt tree imports only the standard library, so it builds for
// GOOS=js GOARCH=wasm and can be reused in a browser client.
package crdt
