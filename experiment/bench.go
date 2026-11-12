package experiment

import (
	"errors"
	"fmt"
	"io"

	"go.yaml.in/yaml/v3"

	"github.com/StanislavSizhuk/crdtsim/report"
)

// BenchFile is the M6 file of the benchmark directory (tech.md §10).
const BenchFile = "bench.csv"

// BenchConfig is the config of the benchmark experiment E6
// (experiments/e6.yaml): go test runs the benchmarks, so it only names the
// experiment and says what the report shows (tech.md §12.2).
type BenchConfig struct {
	Name        string      `yaml:"name"`
	Description string      `yaml:"description"`
	Report      report.Spec `yaml:"report"`
}

// LoadBench reads and validates a benchmark config. Unknown keys are
// errors, like in Load.
func LoadBench(r io.Reader) (*BenchConfig, error) {
	dec := yaml.NewDecoder(r)
	dec.KnownFields(true)
	var c BenchConfig
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("experiment: %w: %w", ErrConfig, err)
	}
	if c.Name == "" {
		return nil, fmt.Errorf("experiment: %w: %w", ErrConfig, errors.New("name is empty"))
	}
	if err := c.Report.Validate(); err != nil {
		return nil, fmt.Errorf("experiment: %w: %w", ErrConfig, err)
	}
	return &c, nil
}
