// Package rga implements the replicated growable array: an ordered list whose
// node IDs are Lamport timestamps and whose deleted nodes stay as tombstones
// that anchor later inserts (tech.md §5.4).
package rga
