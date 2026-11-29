package aggregate

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/execution/pipeline"
)

func TestJoinBuildFloatKernelPreservesOrderAndNulls(t *testing.T) {
	for _, id := range []types.LogicalTypeID{types.Float, types.Double} {
		for _, values := range [][]float64{{1e20, 1, -1e20, 3}, {math.Inf(1), math.Inf(-1), 2}, {math.NaN(), 1}, {math.Copysign(0, -1)}} {
			typ := types.LogicalType{ID: id}
			width, _ := typ.FixedSize()
			rows := [][]byte{nil, {1}}
			for _, value := range values {
				row := make([]byte, width+1)
				if id == types.Float {
					binary.LittleEndian.PutUint32(row[1:], math.Float32bits(float32(value)))
				} else {
					binary.LittleEndian.PutUint64(row[1:], math.Float64bits(value))
				}
				rows = append(rows, row)
			}
			column := joinAggregateColumn{column: 0, offset: 1, width: width, batch: pipeline.JoinBatch{BuildRows: rows}}
			bound := BoundSpec{Spec: Spec{Kind: Sum}, InputType: typ}
			state := make([]byte, aggregateStateWidth)
			want := 0.0
			for batch := 0; batch < 2; batch++ {
				for _, value := range values {
					if id == types.Float {
						value = float64(float32(value))
					}
					want += value
				}
				handled, err := updateJoinBuildFixed(context.Background(), state, bound, &column)
				if !handled || err != nil {
					t.Fatalf("handled=%v error=%v", handled, err)
				}
				got := math.Float64frombits(binary.LittleEndian.Uint64(state[16:24]))
				if state[0] == 0 || (math.IsNaN(want) && !math.IsNaN(got)) || (!math.IsNaN(want) && math.Float64bits(got) != math.Float64bits(want)) {
					t.Fatalf("type=%v got=%v want=%v", id, got, want)
				}
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err := updateJoinBuildFixed(ctx, state, bound, &column); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			state = make([]byte, aggregateStateWidth)
			column.batch.BuildRows = rows[:2]
			if _, err := updateJoinBuildFixed(context.Background(), state, bound, &column); err != nil || state[0] != 0 {
				t.Fatal("all-NULL SUM changed")
			}
		}
	}
}
