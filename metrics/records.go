package metrics

import (
	"errors"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// record is one visible record of a value in the ListDoc layout: its ID
// and its field values.
type record struct {
	id     string
	values [][]byte
}

// parseRecords decodes a value in the ListDoc layout of tech.md §5.4: a
// collection of visible records in list order, copies included, each a
// record ID and a collection of (field, value). M7 and M8 read the final
// values of every mode and of the baseline through it.
func parseRecords(value []byte) ([]record, error) {
	r := codec.NewReader(value)
	// A record takes at least an empty ID and a field count, a field at
	// least an empty name and an empty value: two bytes each.
	n := r.Count(2)
	recs := make([]record, 0, n)
	for i := 0; i < n && r.Err() == nil; i++ {
		rec := record{id: r.Text()}
		for range r.Count(2) {
			r.Text()
			rec.values = append(rec.values, r.Bytes())
		}
		recs = append(recs, rec)
	}
	if err := r.Finish(); err != nil {
		return nil, fmt.Errorf("metrics: parse records: %w", err)
	}
	return recs, nil
}

// MoveDuplicates is M8 move_duplicates: the extra copies of record IDs in
// a final value in the ListDoc layout, per MoveRecord op of the trace
// (tech.md §10). Only concurrent moves make copies.
func MoveDuplicates(value []byte, moves int) (float64, error) {
	if moves < 1 {
		return 0, errors.New("metrics: move_duplicates needs at least one move")
	}
	recs, err := parseRecords(value)
	if err != nil {
		return 0, err
	}
	distinct := make(map[string]struct{}, len(recs))
	for _, r := range recs {
		distinct[r.id] = struct{}{}
	}
	return float64(len(recs)-len(distinct)) / float64(moves), nil
}
