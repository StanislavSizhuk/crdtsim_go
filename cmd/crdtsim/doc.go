// Command crdtsim runs CRDT replication scenarios in the unreliable network
// simulator and reports the results (tech.md §12).
//
// Usage:
//
//	crdtsim <command> [flags]
//
// Commands:
//
//	run      run every sweep point × kind × mode × topology of a config with one seed:
//	         crdtsim run -config experiments/e0-smoke.yaml -seed 1 -out results/smoke
//	sweep    run every sweep point × kind × mode × topology with the seeds 1..seeds
//	         and aggregate them over seeds:
//	         crdtsim sweep -config experiments/e2.yaml -out results/e2 -workers 4
//	verify   run the E0 correctness config, experiments/e0.yaml by default:
//	         crdtsim verify -seeds 200 -out results/e0 -workers 4
//	report   write the HTML report and the 300 dpi PNG charts of a results directory:
//	         crdtsim report -in results/final -html results/report.html -png results/fig
//	trace    write the JSONL workload trace of a config for one seed and kind:
//	         crdtsim trace -config experiments/e0-smoke.yaml -seed 1 -out trace.jsonl
//	benchcsv convert go test -bench -benchmem output into bench.csv (E6):
//	         crdtsim benchcsv -in results/e6/bench.txt -out results/e6/bench.csv
//	version  print the commit and the Go version of this build
//
// Exit codes: 0 success, 1 runtime error, 2 config error, 3 no convergence.
package main
