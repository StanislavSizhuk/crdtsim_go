package workload_test

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/workload"
)

func writeJSONL(t interface{ Fatalf(string, ...any) }, ops []workload.Op) []byte {
	var buf bytes.Buffer
	if err := workload.WriteJSONL(&buf, ops); err != nil {
		t.Fatalf("WriteJSONL: %v", err)
	}
	return buf.Bytes()
}

// T4.1 criterion: a generated trace reads back from JSONL unchanged.
func TestJSONLRoundtrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := genPayloadParams(t)
		ops := workload.Generate(p, rng(rapid.Uint64().Draw(t, "seed")))
		data := writeJSONL(t, ops)
		got, err := workload.ReadJSONL(bytes.NewReader(data))
		if err != nil {
			t.Fatalf("ReadJSONL: %v", err)
		}
		if !reflect.DeepEqual(got, ops) {
			t.Fatalf("roundtrip changed the trace:\n%s", data)
		}
		if n := bytes.Count(data, []byte("\n")); n != len(ops) {
			t.Fatalf("%d lines for %d ops", n, len(ops))
		}
	})
}

// Section 7: one object per line with the listed keys, the kind by name,
// the value in lowercase hex, zero payload fields left out.
func TestJSONLFormat(t *testing.T) {
	ops := []workload.Op{
		{ID: 1, At: 0, Replica: 2, Kind: workload.OpInc, N: 1},
		{ID: 2, At: 250, Replica: 3, Kind: workload.OpEditField, Field: "qty",
			Value: []byte{0, 0, 0, 0, 0, 0, 0, 2, 0xab}, Pos: 0.5},
		{ID: 3, At: 250, Replica: 1, Kind: workload.OpPut, Elem: "k7", Value: []byte{0, 0, 0, 0, 0, 0, 0, 3}},
		{ID: 4, At: 9000, Replica: 1, Kind: workload.OpMoveRecord, Pos: 0.25, To: 1e-7},
	}
	want := `{"id":1,"at":0,"replica":2,"kind":"inc","n":1}
{"id":2,"at":250,"replica":3,"kind":"edit_field","field":"qty","value":"0000000000000002ab","pos":0.5}
{"id":3,"at":250,"replica":1,"kind":"put","elem":"k7","value":"0000000000000003"}
{"id":4,"at":9000,"replica":1,"kind":"move_record","pos":0.25,"to":1e-7}
`
	if got := string(writeJSONL(t, ops)); got != want {
		t.Fatalf("WriteJSONL =\n%s\nwant\n%s", got, want)
	}
	got, err := workload.ReadJSONL(strings.NewReader(want))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, ops) {
		t.Fatalf("ReadJSONL = %+v, want %+v", got, ops)
	}
	if got := writeJSONL(t, nil); len(got) != 0 {
		t.Errorf("empty trace written as %q", got)
	}
	if got, err := workload.ReadJSONL(strings.NewReader("")); err != nil || len(got) != 0 {
		t.Errorf("ReadJSONL(\"\") = %v, %v; want no ops", got, err)
	}
	// The last line may lack its newline.
	if got, err := workload.ReadJSONL(strings.NewReader(strings.TrimSuffix(want, "\n"))); err != nil || len(got) != 4 {
		t.Errorf("without the final newline: %d ops, %v", len(got), err)
	}
}

// ReadJSONL is strict (section 7): input that is not a valid trace is an
// error naming the line.
func TestReadJSONLRejects(t *testing.T) {
	const ok = `{"id":1,"at":5,"replica":1,"kind":"inc","n":1}` + "\n"
	tests := []struct{ name, input, line string }{
		{"unknown key", `{"id":1,"at":0,"replica":1,"kind":"inc","x":1}`, "line 1"},
		{"unknown kind", `{"id":1,"at":0,"replica":1,"kind":"increment"}`, "line 1"},
		{"missing kind", `{"id":1,"at":0,"replica":1}`, "line 1"},
		{"uppercase hex", `{"id":1,"at":0,"replica":1,"kind":"set","value":"0A"}`, "line 1"},
		{"bad hex", `{"id":1,"at":0,"replica":1,"kind":"set","value":"0g"}`, "line 1"},
		{"odd hex", `{"id":1,"at":0,"replica":1,"kind":"set","value":"abc"}`, "line 1"},
		{"replica 0", `{"id":1,"at":0,"replica":0,"kind":"inc"}`, "line 1"},
		{"replica too large", `{"id":1,"at":0,"replica":4294967296,"kind":"inc"}`, "line 1"},
		{"negative replica", `{"id":1,"at":0,"replica":-1,"kind":"inc"}`, "line 1"},
		{"pos 1", `{"id":1,"at":0,"replica":1,"kind":"remove","pos":1}`, "line 1"},
		{"negative pos", `{"id":1,"at":0,"replica":1,"kind":"remove","pos":-0.1}`, "line 1"},
		{"to 1.5", `{"id":1,"at":0,"replica":1,"kind":"move","pos":0.1,"to":1.5}`, "line 1"},
		{"negative time", `{"id":1,"at":-1,"replica":1,"kind":"inc"}`, "line 1"},
		{"id 0", `{"id":0,"at":0,"replica":1,"kind":"inc"}`, "line 1"},
		{"fractional id", `{"id":1.5,"at":0,"replica":1,"kind":"inc"}`, "line 1"},
		{"repeated id", ok + `{"id":1,"at":5,"replica":2,"kind":"inc"}`, "line 2"},
		{"decreasing id", ok + `{"id":0,"at":5,"replica":2,"kind":"inc"}`, "line 2"},
		{"time goes back", ok + `{"id":2,"at":4,"replica":2,"kind":"inc"}`, "line 2"},
		{"empty line", ok + "\n" + `{"id":2,"at":5,"replica":1,"kind":"inc"}`, "line 2"},
		{"two objects on a line", strings.TrimSuffix(ok, "\n") + ` {"id":2,"at":5,"replica":1,"kind":"inc"}`, "line 1"},
		{"trailing garbage", strings.TrimSuffix(ok, "\n") + "x", "line 1"},
		{"not an object", "[1,2]", "line 1"},
		{"truncated", `{"id":1,"at":0`, "line 1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ops, err := workload.ReadJSONL(strings.NewReader(tt.input))
			if err == nil {
				t.Fatalf("ReadJSONL = %+v, want an error", ops)
			}
			if !strings.Contains(err.Error(), tt.line) {
				t.Errorf("error %q does not name %s", err, tt.line)
			}
		})
	}
}

// T8-style fuzzing of the trace decoder: it returns an error or a trace,
// never panics, and a trace it accepts writes back to a trace that reads
// the same.
func FuzzReadJSONL(f *testing.F) {
	f.Add([]byte(`{"id":1,"at":0,"replica":2,"kind":"inc","n":1}` + "\n"))
	f.Add([]byte(`{"id":2,"at":250,"replica":3,"kind":"edit_field","field":"qty","value":"0000000000000002ab","pos":0.5}`))
	f.Add([]byte(`{"id":4,"at":9000,"replica":1,"kind":"move_record","pos":0.25,"to":1e-7}` + "\n" + `{"id":5`))
	f.Fuzz(func(t *testing.T, data []byte) {
		ops, err := workload.ReadJSONL(bytes.NewReader(data))
		if err != nil {
			return
		}
		again, err := workload.ReadJSONL(bytes.NewReader(writeJSONL(t, ops)))
		if err != nil {
			t.Fatalf("an accepted trace does not read back: %v", err)
		}
		if !reflect.DeepEqual(again, ops) {
			t.Fatalf("roundtrip of an accepted trace changed it")
		}
	})
}
