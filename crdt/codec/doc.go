// Package codec implements the canonical binary encoding of states and
// operations: uvarint integers, length-prefixed bytes and strings, and maps
// and sets in sorted order, so that equal values encode to equal bytes
// (tech.md §5.2).
package codec
