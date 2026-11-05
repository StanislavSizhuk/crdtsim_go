// Package adapter turns workload operations into type-specific mutator calls.
// There is one adapter per CRDT kind, shared by all modes, so every mode runs
// the same sequence of operations (tech.md §6.4).
package adapter
