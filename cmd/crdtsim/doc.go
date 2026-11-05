// Command crdtsim runs CRDT replication scenarios in the unreliable network
// simulator and reports the results (tech.md §12).
//
// Usage:
//
//	crdtsim <command> [flags]
//
// Commands:
//
//	run      run every kind × mode × topology of a config with one seed:
//	         crdtsim run -config experiments/e0-smoke.yaml -seed 1 -out results/smoke
//	trace    write the JSONL workload trace of a config for one seed:
//	         crdtsim trace -config experiments/e0-smoke.yaml -seed 1 -out trace.jsonl
//	version  print the commit and the Go version of this build
//
// Exit codes: 0 success, 1 runtime error, 2 config error, 3 no convergence.
package main
