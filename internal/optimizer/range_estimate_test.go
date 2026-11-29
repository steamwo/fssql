package optimizer

import (
	"math"
	"strconv"
	"testing"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/planner"
	"github.com/steamwo/fssql/internal/sql/binder"
)

func TestRangeCardinalityBoundsAndUnknowns(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []int64
		rows uint64
	}{
		{"range", []int64{1000}, 1000}, {"range", []int64{-1}, 0}, {"range", []int64{3, 3}, 0},
		{"generate_series", []int64{3, 3}, 1}, {"range", []int64{0, 10, 3}, 4}, {"generate_series", []int64{0, 9, 3}, 4},
		{"range", []int64{10, 0, -3}, 4}, {"generate_series", []int64{10, 1, -3}, 4},
		{"range", []int64{0, 10, -1}, 0}, {"range", []int64{math.MinInt64, math.MaxInt64, 1}, math.MaxUint64},
		{"range", []int64{math.MaxInt64, math.MinInt64, math.MinInt64}, 2},
	} {
		plan := &planner.LogicalPlan{Scan: &planner.ScanSpec{Function: tc.name}}
		for _, arg := range tc.args {
			plan.Projection = append(plan.Projection, &binder.BoundExpression{Kind: binder.BoundCast, Type: types.LogicalType{ID: types.BigInt}, Children: []*binder.BoundExpression{{Kind: binder.BoundLiteral, Type: types.LogicalType{ID: types.BigInt}, Literal: strconv.FormatInt(arg, 10)}}})
		}
		got := estimateBuiltinApply(plan, planner.CardinalityEstimate{Rows: 1, Confidence: 1})
		if got.Rows != tc.rows || got.Confidence != 1 {
			t.Fatalf("%s%v: %+v want %d", tc.name, tc.args, got, tc.rows)
		}
	}
	plan := &planner.LogicalPlan{Scan: &planner.ScanSpec{Function: "range"}, Projection: []*binder.BoundExpression{{Kind: binder.BoundColumn, Type: types.LogicalType{ID: types.BigInt}}}}
	if got := estimateBuiltinApply(plan, planner.CardinalityEstimate{Rows: 100, Confidence: 1}); got.Confidence != 0 {
		t.Fatal("correlated range became known")
	}
}
