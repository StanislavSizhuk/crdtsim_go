package metrics

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

type record struct {
	id     string
	values [][]byte
}

func parseRecords(value []byte) ([]record, error) {
	r := codec.NewReader(value)
	// a record takes at least an empty ID and a field count, a field at least an
	// empty name and an empty value: two bytes each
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

func LostUpdateRate(crdtValue, baseValue []byte) (float64, error) {
	vc, err := visibleOps(crdtValue)
	if err != nil {
		return 0, err
	}
	vb, err := visibleOps(baseValue)
	if err != nil {
		return 0, err
	}
	if len(vc) == 0 {
		return 0, nil
	}
	lost := 0
	for id := range vc {
		if _, ok := vb[id]; !ok {
			lost++
		}
	}
	return float64(lost) / float64(len(vc)), nil
}

func visibleOps(value []byte) (map[uint64]struct{}, error) {
	recs, err := parseRecords(value)
	if err != nil {
		return nil, err
	}
	ids := map[uint64]struct{}{}
	for _, r := range recs {
		for _, v := range r.values {
			if len(v) >= 8 {
				ids[binary.BigEndian.Uint64(v)] = struct{}{}
			}
		}
	}
	return ids, nil
}
