package sim_test

import (
	"fmt"
	"math"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/sim"
)

// netRun runs 10 probes that send to 2 peers every second until stop; the
// deadline leaves 100 s, a thousand mean jitters, for the last messages to
// land.
func netRun(t *testing.T, loss, dup float64, stop int64, seed uint64) (*ledger, sim.Result) {
	t.Helper()
	cfg := probeCfg
	cfg.Loss, cfg.Dup = loss, dup
	cfg.HealMax = stop + 100_000
	devices, log := newProbes(10, stop)
	res, err := sim.Run(cfg, devices, neverOracle{}, nil, seed)
	if err != nil {
		t.Fatal(err)
	}
	return log, res
}

// copies counts the messages that arrived 0, 1 and 2 times; more copies than
// two fail the test.
func copies(t *testing.T, log *ledger) (lost, once, twice int) {
	t.Helper()
	for n, times := range log.arrived {
		switch len(times) {
		case 0:
			lost++
		case 1:
			once++
		case 2:
			twice++
		default:
			t.Fatalf("message %d arrived %d times", n, len(times))
		}
	}
	return lost, once, twice
}

// checkTraffic checks that every created message counts toward traffic,
// lost ones and duplicates included (tech.md §8.2). Probe payloads are
// 9-byte StateMsgs.
func checkTraffic(t *testing.T, res sim.Result, created int) {
	t.Helper()
	for _, m := range []string{"traffic_msgs", "traffic_msgs_state"} {
		if got := summaryValue(t, res, m); got != float64(created) {
			t.Errorf("%s = %v, want %d", m, got, created)
		}
	}
	if got := summaryValue(t, res, "traffic_bytes"); got != float64(9*created) {
		t.Errorf("traffic_bytes = %v, want %d", got, 9*created)
	}
}

// T17: on a fault-free network every message is delivered exactly once, to
// its receiver, from its sender, no earlier than LatencyBase after sending.
func TestT17FaultFreeDeliversOnce(t *testing.T) {
	log, res := netRun(t, 0, 0, 500_000, 1)
	if len(log.sent) < 9_000 {
		t.Fatalf("only %d messages sent", len(log.sent))
	}
	for n, times := range log.arrived {
		if len(times) != 1 {
			t.Fatalf("message %d arrived %d times", n, len(times))
		}
		if lat := times[0] - log.sent[n].At; lat < probeCfg.LatencyBase {
			t.Fatalf("message %d took %d ms, below the base latency %d", n, lat, probeCfg.LatencyBase)
		}
	}
	checkTraffic(t, res, len(log.sent))
}

// Over 10⁵ messages the measured loss rate is within 3σ of Loss, and the
// share of delivered messages that arrive twice is within 3σ of Dup, where
// σ is the standard deviation of a binomial share (T1.2).
func TestLossAndDupRates(t *testing.T) {
	cases := []struct{ loss, dup float64 }{
		{0.05, 0.02}, // the defaults of tech.md §12.1
		{0.1, 0},
		{0.3, 0.1}, // E0
		{0.5, 0.5},
		{0, 0.3},
	}
	within3Sigma := func(t *testing.T, what string, hits, n int, p float64) {
		t.Helper()
		rate := float64(hits) / float64(n)
		if sd := math.Sqrt(p * (1 - p) / float64(n)); math.Abs(rate-p) > 3*sd {
			t.Errorf("%s rate %.5f over %d messages, want %v ± %.5f", what, rate, n, p, 3*sd)
		}
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("loss=%v,dup=%v", tc.loss, tc.dup), func(t *testing.T) {
			log, res := netRun(t, tc.loss, tc.dup, 5_500_000, 1)
			n := len(log.sent)
			if n < 100_000 {
				t.Fatalf("only %d messages sent", n)
			}
			lost, once, twice := copies(t, log)
			within3Sigma(t, "loss", lost, n, tc.loss)
			within3Sigma(t, "duplication", twice, once+twice, tc.dup)
			checkTraffic(t, res, n+twice)

			// The copies of a message have independent latencies, so with
			// a jitter of 100 ms they rarely land in the same millisecond.
			same := 0
			for _, times := range log.arrived {
				if len(times) == 2 && times[0] == times[1] {
					same++
				}
			}
			if twice > 0 && float64(same) > 0.05*float64(twice) {
				t.Errorf("%d of %d duplicates arrived in the same ms as the original", same, twice)
			}
		})
	}
}

// Probability 1 is certain: everything is lost, or everything arrives twice.
func TestCertainLossAndDup(t *testing.T) {
	log, res := netRun(t, 1, 0.5, 100_000, 1)
	if lost, _, _ := copies(t, log); lost != len(log.sent) {
		t.Errorf("loss 1: %d of %d messages lost", lost, len(log.sent))
	}
	checkTraffic(t, res, len(log.sent))

	log, res = netRun(t, 0, 1, 100_000, 1)
	if _, _, twice := copies(t, log); twice != len(log.sent) {
		t.Errorf("dup 1: %d of %d messages arrived twice", twice, len(log.sent))
	}
	checkTraffic(t, res, 2*len(log.sent))
}
