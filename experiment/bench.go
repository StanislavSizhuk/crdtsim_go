package experiment

import (
	"errors"
	"fmt"
	"io"

	"go.yaml.in/yaml/v3"

	"github.com/StanislavSizhuk/crdtsim_go/report"
)

const BenchFile = "bench.csv"

type BenchConfig struct {
	Name        string      `yaml:"name"`
	Description string      `yaml:"description"`
	Report      report.Spec `yaml:"report"`
}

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
