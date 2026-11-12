package experiment_test

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/experiment"
)

// Every experiment config of the repository loads, its report section
// included: make exp-all and make report never stop on a config error.
func TestExperimentConfigs(t *testing.T) {
	paths, err := filepath.Glob("../experiments/e*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, p := range paths {
		base := strings.TrimSuffix(filepath.Base(p), ".yaml")
		names[base] = true
		if base == "e6" {
			if _, err := experiment.LoadBench(strings.NewReader(string(mustRead(t, p)))); err != nil {
				t.Errorf("%s: %v", p, err)
			}
			continue
		}
		c, err := experiment.LoadFile(p)
		if err != nil {
			t.Errorf("%s: %v", p, err)
			continue
		}
		if base != "e0-smoke" && c.Name != base {
			t.Errorf("%s has name %q: the exp column would not match its directory", p, c.Name)
		}
		if base != "e0" && base != "e0-smoke" && len(c.Report.Charts) == 0 {
			t.Errorf("%s has no charts", p)
		}
	}
	for _, e := range []string{"e0", "e1", "e2", "e3", "e4", "e5", "e6", "e7", "e8"} {
		if !names[e] {
			t.Errorf("experiments/%s.yaml is missing", e)
		}
	}
}
