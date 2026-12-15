package workload

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
)

type jsonOp struct {
	ID      uint64  `json:"id"`
	At      int64   `json:"at"`
	Replica uint64  `json:"replica"`
	Kind    string  `json:"kind"`
	N       int64   `json:"n,omitempty"`
	Elem    string  `json:"elem,omitempty"`
	Field   string  `json:"field,omitempty"`
	Value   string  `json:"value,omitempty"`
	Pos     float64 `json:"pos,omitempty"`
	To      float64 `json:"to,omitempty"`
}

func WriteJSONL(w io.Writer, ops []Op) error {
	bw := bufio.NewWriter(w)
	for _, op := range ops {
		line, err := json.Marshal(jsonOp{
			ID: op.ID, At: op.At, Replica: uint64(op.Replica), Kind: op.Kind.String(),
			N: op.N, Elem: op.Elem, Field: op.Field, Value: hex.EncodeToString(op.Value),
			Pos: op.Pos, To: op.To,
		})
		if err != nil {
			return fmt.Errorf("workload: write op %d: %w", op.ID, err)
		}
		bw.Write(line)
		bw.WriteByte('\n')
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("workload: write trace: %w", err)
	}
	return nil
}

func ReadJSONL(r io.Reader) ([]Op, error) {
	br := bufio.NewReader(r)
	ops := []Op{}
	for n := 1; ; n++ {
		line, err := br.ReadBytes('\n')
		if len(line) == 0 && errors.Is(err, io.EOF) {
			return ops, nil
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("workload: read trace: %w", err)
		}
		op, perr := parseLine(line)
		if perr == nil && len(ops) > 0 {
			perr = checkOrder(ops[len(ops)-1], op)
		}
		if perr != nil {
			return nil, fmt.Errorf("workload: trace line %d: %w", n, perr)
		}
		ops = append(ops, op)
		if err != nil {
			return ops, nil
		}
	}
}

func parseLine(line []byte) (Op, error) {
	if len(bytes.TrimSpace(line)) == 0 {
		return Op{}, errors.New("empty line")
	}
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.DisallowUnknownFields()
	var j jsonOp
	if err := dec.Decode(&j); err != nil {
		return Op{}, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Op{}, errors.New("data after the op")
	}
	kind, err := ParseOpKind(j.Kind)
	if err != nil {
		return Op{}, err
	}
	val, err := hex.DecodeString(j.Value)
	if err != nil || hex.EncodeToString(val) != j.Value {
		return Op{}, fmt.Errorf("value %q is not lowercase hex", j.Value)
	}
	if len(val) == 0 {
		val = nil
	}
	switch {
	case j.ID == 0:
		return Op{}, errors.New("id 0")
	case j.At < 0:
		return Op{}, fmt.Errorf("negative time %d", j.At)
	case j.Replica == 0 || j.Replica > math.MaxUint32:
		return Op{}, fmt.Errorf("replica %d outside 1..%d", j.Replica, uint32(math.MaxUint32))
	case !(j.Pos >= 0 && j.Pos < 1):
		return Op{}, fmt.Errorf("pos %v outside [0, 1)", j.Pos)
	case !(j.To >= 0 && j.To < 1):
		return Op{}, fmt.Errorf("to %v outside [0, 1)", j.To)
	}
	return Op{
		ID: j.ID, At: j.At, Replica: clock.ReplicaID(j.Replica), Kind: kind,
		N: j.N, Elem: j.Elem, Field: j.Field, Value: val, Pos: j.Pos, To: j.To,
	}, nil
}

func checkOrder(prev, op Op) error {
	switch {
	case op.ID <= prev.ID:
		return fmt.Errorf("id %d does not follow id %d", op.ID, prev.ID)
	case op.At < prev.At:
		return fmt.Errorf("time %d is before the previous op's %d", op.At, prev.At)
	}
	return nil
}
