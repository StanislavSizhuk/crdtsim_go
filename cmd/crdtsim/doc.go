// Command crdtsim runs CRDT replication scenarios in the unreliable network
// simulator and reports the results (tech.md §12).
//
// Usage:
//
//	crdtsim <command> [flags]
//
// Commands:
//
//	version  print the commit and the Go version of this build
//
// Exit codes: 0 success, 1 runtime error, 2 config error, 3 no convergence.
package main
