package aggregate

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/semantics"
)

func TestFusedDoubleStatsMatchIndividualStates(t *testing.T) {
	ctx := context.Background()
	typ := types.LogicalType{ID: types.Double}
	for _, agg := range []Kind{Avg, Sum} {
		mm, scope, bm := aggEnv(1 << 20)
		a, err := NewHashAggregate(scope, bm, []types.LogicalType{typ}, nil, []Spec{{Kind: Count}, {Kind: Max}, {Kind: agg}, {Kind: Min}}, 8)
		if err != nil {
			t.Fatal(err)
		}
		var want [4][aggregateStateWidth]byte
		for batch, values := range [][]float64{{0}, {math.Copysign(0, -1), 0}, {1e16, 1}, {-1e16, 1, 2}, {math.Float64frombits(0x7ff8000000000002), math.NaN(), math.Inf(1), math.Inf(-1)}} {
			v, err := vector.NewFlat(scope, bm, typ, len(values)+1)
			if err != nil {
				t.Fatal(err)
			}
			for row, value := range values {
				v.SetFloat64(row, value)
			}
			v.SetNull(len(values))
			if batch == 0 {
				v.SetNull(0)
			}
			chunk := &vector.DataChunk{Columns: []*vector.Vector{v}, Cardinality: v.Count()}
			if err := a.Consume(ctx, chunk); err != nil {
				t.Fatal(err)
			}
			states := a.states.Bytes()
			for i, bound := range a.specs {
				if ok, err := a.updateGlobalFixed(ctx, want[i][:], bound, chunk); !ok || err != nil {
					t.Fatalf("handled=%v err=%v", ok, err)
				}
				if got := a.stateAt(states, 0, i); !bytes.Equal(got, want[i][:]) {
					t.Fatalf("batch=%d kind=%d got=%x want=%x", batch, bound.Spec.Kind, got, want[i])
				}
			}
			if batch == 4 && agg == Avg {
				binary.LittleEndian.PutUint64(a.stateAt(states, 0, 2)[8:], math.MaxUint64)
				if ok, err := a.consumeDoubleStats(ctx, chunk, states); !ok || !errors.Is(err, semantics.ErrOverflow) {
					t.Fatalf("overflow: %v %v", ok, err)
				}
				cancelCtx, cancel := context.WithCancel(ctx)
				cancel()
				if ok, err := a.consumeDoubleStats(cancelCtx, chunk, states); !ok || !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v %v", ok, err)
				}
			}
			chunk.Release()
		}
		a.Release()
		if mm.Used() != 0 {
			t.Fatalf("leaked %d", mm.Used())
		}
	}
}

func TestDictionaryHistogramCombinesDuplicateKeysAcrossBatches(t *testing.T) {
	ctx := context.Background()
	for _, distinct := range []bool{false, true} {
		mm, scope, bm := aggEnv(1 << 20)
		specs := []Spec{{Kind: CountStar}}
		if distinct {
			specs = nil
		}
		a, err := NewHashAggregate(scope, bm, []types.LogicalType{{ID: types.Varchar}}, []int{0}, specs, 8)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]int64{"a": 15, "b": 15, "NULL": 10}
		for _, labels := range [][]string{{"a", "b", "a", "", "unused"}, {"b", "a", "b", "", "unused"}} {
			child, err := vector.NewFlat(scope, bm, types.LogicalType{ID: types.Varchar}, len(labels))
			if err != nil {
				t.Fatal(err)
			}
			for i, label := range labels {
				if i == 3 {
					child.SetNull(i)
				} else if err := child.SetString(i, label); err != nil {
					t.Fatal(err)
				}
			}
			sel := vector.NewSelectionVector(20)
			for row := 0; row < 20; row++ {
				sel.Set(row, row%4)
			}
			key, err := vector.NewOwnedDictionary(scope, child, sel)
			if err != nil {
				t.Fatal(err)
			}
			input := &vector.DataChunk{Columns: []*vector.Vector{key}, Cardinality: 20}
			if err := a.Consume(ctx, input); err != nil {
				t.Fatal(err)
			}
			input.Release()
		}
		result, err := a.Finalize(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if result.Cardinality != len(want) {
			t.Fatalf("groups=%d", result.Cardinality)
		}
		for row := 0; row < result.Cardinality; row++ {
			key, valid := result.Columns[0].String(row)
			if !valid {
				key = "NULL"
			}
			n, ok := want[key]
			if !ok {
				t.Fatalf("unexpected or duplicate group %q", key)
			}
			if !distinct {
				if got, ok := result.Columns[1].Int64(row); !ok || n != got {
					t.Fatalf("%q count=%d valid=%v want=%d", key, got, ok, n)
				}
			}
			delete(want, key)
		}
		result.Release()
		a.Release()
		if mm.Used() != 0 {
			t.Fatalf("leaked %d", mm.Used())
		}
	}
}
