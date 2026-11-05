// Package workload generates operation traces from seeded parameters and reads
// and writes them as JSON Lines (tech.md §7). Traces do not depend on replica
// state, so one trace serves every mode and the baseline.
package workload
