package metrics_test

import (
	"errors"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/metrics"
)

// M4 tombstone_ratio of one replica: Tombstones / (Live + Tombstones), 0
// when there are neither (tech.md §10).
func TestTombstoneRatio(t *testing.T) {
	for _, tt := range []struct {
		s    metrics.Sizes
		want float64
	}{
		{metrics.Sizes{}, 0},
		{metrics.Sizes{Live: 5}, 0},
		{metrics.Sizes{Tombstones: 2}, 1},
		{metrics.Sizes{Live: 1, Tombstones: 3}, 0.75},
	} {
		if got := tt.s.TombstoneRatio(); got != tt.want {
			t.Errorf("%+v: TombstoneRatio() = %v, want %v", tt.s, got, tt.want)
		}
	}
}

// docValue encodes records in the ListDoc value layout (tech.md §5.4): each
// record is its ID followed by field and value pairs.
func docValue(recs ...[]string) []byte {
	var w codec.Writer
	w.Count(len(recs))
	for _, r := range recs {
		w.Text(r[0])
		w.Count((len(r) - 1) / 2)
		for i := 1; i+1 < len(r); i += 2 {
			w.Text(r[i])
			w.Bytes([]byte(r[i+1]))
		}
	}
	return w.Data()
}

// M8 move_duplicates: extra copies of record IDs in the final value per
// MoveRecord op of the trace (tech.md §10).
func TestMoveDuplicates(t *testing.T) {
	tests := []struct {
		name  string
		value []byte
		moves int
		want  float64
	}{
		{"empty list", docValue(), 3, 0},
		{"no copies", docValue([]string{"r1.1", "name", "a"}, []string{"r2.1"}), 4, 0},
		{"one copy", docValue([]string{"r1.1", "name", "a"}, []string{"r2.1"}, []string{"r1.1", "name", "a"}), 4, 0.25},
		{"three copies of one record", docValue([]string{"r1.1"}, []string{"r1.1"}, []string{"r2.1"}, []string{"r1.1"}, []string{"r1.1"}), 2, 1.5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := metrics.MoveDuplicates(tt.value, tt.moves)
			if err != nil || got != tt.want {
				t.Errorf("MoveDuplicates = %v, %v; want %v", got, err, tt.want)
			}
		})
	}
	if _, err := metrics.MoveDuplicates(docValue(), 0); err == nil {
		t.Error("MoveDuplicates with no moves succeeded")
	}
	valid := docValue([]string{"r1.1", "name", "a"})
	for name, bad := range map[string][]byte{
		"truncated":      valid[:len(valid)-1],
		"trailing bytes": append(append([]byte{}, valid...), 0),
		"huge count":     {0xff, 0x01},
	} {
		if _, err := metrics.MoveDuplicates(bad, 1); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("%s: MoveDuplicates = %v, want ErrCorrupt", name, err)
		}
	}
}

// opValue is a value the trace writes: the op ID as 8 big-endian bytes,
// then a tail.
func opValue(id uint64, tail string) string {
	b := []byte{byte(id >> 56), byte(id >> 48), byte(id >> 40), byte(id >> 32), byte(id >> 24), byte(id >> 16), byte(id >> 8), byte(id)}
	return string(b) + tail
}

// M7 lost_update_rate = card(V_crdt \ V_base) / card(V_crdt), where V is
// the set of op IDs that start a field value of a visible record; values
// shorter than an ID are skipped (tech.md §10).
func TestLostUpdateRate(t *testing.T) {
	crdtValue := docValue(
		[]string{"r1.1", "name", opValue(1, "a"), "qty", opValue(2, "")},
		[]string{"r2.1", "name", opValue(3, "xyz"), "note", "ab"},
		[]string{"r1.1", "name", opValue(1, "a"), "qty", opValue(2, "")}, // a copy counts once
	)
	tests := []struct {
		name string
		base []byte
		want float64
	}{
		{"same value", crdtValue, 0},
		{"one of three lost", docValue([]string{"r1.1", "name", opValue(1, "a")}, []string{"r2.1", "name", opValue(3, "q")}), 1.0 / 3},
		{"extra ops of the baseline do not count", docValue([]string{"r1.1", "name", opValue(1, ""), "qty", opValue(2, ""), "note", opValue(9, "")}, []string{"r7.7", "name", opValue(3, "")}), 0},
		{"everything lost", docValue(), 1},
		{"short values are no ops", docValue([]string{"r1.1", "name", "ab"}), 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, err := metrics.LostUpdateRate(crdtValue, tt.base); err != nil || got != tt.want {
				t.Errorf("LostUpdateRate = %v, %v; want %v", got, err, tt.want)
			}
		})
	}
	if got, err := metrics.LostUpdateRate(docValue([]string{"r1.1", "name", "short"}), docValue()); err != nil || got != 0 {
		t.Errorf("no visible ops in the CRDT value: %v, %v; want 0", got, err)
	}
	for name, args := range map[string][2][]byte{
		"corrupt crdt value":     {{0x05}, docValue()},
		"corrupt baseline value": {crdtValue, {0x01}},
	} {
		if _, err := metrics.LostUpdateRate(args[0], args[1]); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("%s: %v, want ErrCorrupt", name, err)
		}
	}
}
