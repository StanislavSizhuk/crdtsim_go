// Package statesync implements state-based replication: every anti-entropy
// round sends the full state to each peer, which joins it (tech.md §6.3).
package statesync
