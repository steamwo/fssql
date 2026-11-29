package optimizer

import (
	"math"
	"strconv"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/planner"
	"github.com/steamwo/fssql/internal/sql/binder"
)

// Literal ranges have known cardinality without executing or materializing
// them. Treating a small range as Unknown otherwise makes a known large file
// look preferable as the hash build input, even with a bounded spill budget.
func estimateBuiltinApply(plan *planner.LogicalPlan, input planner.CardinalityEstimate) planner.CardinalityEstimate {
	if plan.Scan == nil || (plan.Scan.Function != "range" && plan.Scan.Function != "generate_series") || len(plan.Projection) < 1 || len(plan.Projection) > 3 {
		return planner.CardinalityEstimate{}
	}
	var args [3]int64
	hasNull := false
	for i, expr := range plan.Projection {
		value, known, null := constantRangeInteger(expr)
		if !known {
			return planner.CardinalityEstimate{}
		}
		if null {
			hasNull = true
		}
		args[i] = value
	}
	if hasNull {
		return planner.CardinalityEstimate{Confidence: 1}
	}
	start, end, step := int64(0), args[0], int64(1)
	if len(plan.Projection) > 1 {
		start, end = args[0], args[1]
	}
	if len(plan.Projection) == 3 {
		step = args[2]
	}
	if step == 0 {
		return planner.CardinalityEstimate{}
	} // Runtime keeps its existing error.
	inclusive := plan.Scan.Function == "generate_series"
	var distance, stride uint64
	if step > 0 {
		if start > end || start == end && !inclusive {
			return planner.CardinalityEstimate{Confidence: 1}
		}
		distance, stride = uint64(end)-uint64(start), uint64(step)
	} else {
		if start < end || start == end && !inclusive {
			return planner.CardinalityEstimate{Confidence: 1}
		}
		distance, stride = uint64(start)-uint64(end), 0-uint64(step)
	}
	count := distance / stride
	if inclusive || distance%stride != 0 {
		if count != math.MaxUint64 {
			count++
		}
	}
	if input.Confidence <= 0 {
		return planner.CardinalityEstimate{}
	}
	return planner.CardinalityEstimate{Rows: saturatingMul(input.Rows, count), Confidence: input.Confidence}
}

func constantRangeInteger(expr *binder.BoundExpression) (value int64, known, null bool) {
	if expr == nil {
		return 0, false, false
	}
	if expr.SQLNull || expr.Kind == binder.BoundNull {
		return 0, true, true
	}
	if expr.Type.IsUnsignedInteger() || expr.Type.ID < types.TinyInt || expr.Type.ID > types.BigInt {
		return 0, false, false
	}
	switch expr.Kind {
	case binder.BoundLiteral:
		value, err := strconv.ParseInt(expr.Literal, 10, 64)
		return value, err == nil && rangeIntegerFits(value, expr.Type.ID), false
	case binder.BoundCast:
		if len(expr.Children) == 1 {
			value, known, null = constantRangeInteger(expr.Children[0])
			return value, known && (null || rangeIntegerFits(value, expr.Type.ID)), null
		}
	case binder.BoundUnary:
		if len(expr.Children) == 1 && (expr.Op == "+" || expr.Op == "-") {
			value, known, null = constantRangeInteger(expr.Children[0])
			if known && !null && expr.Op == "-" {
				if value == math.MinInt64 {
					return 0, false, false
				}
				value = -value
			}
			return value, known && (null || rangeIntegerFits(value, expr.Type.ID)), null
		}
	}
	return 0, false, false
}

func rangeIntegerFits(value int64, typ types.LogicalTypeID) bool {
	switch typ {
	case types.TinyInt:
		return value >= math.MinInt8 && value <= math.MaxInt8
	case types.SmallInt:
		return value >= math.MinInt16 && value <= math.MaxInt16
	case types.Integer:
		return value >= math.MinInt32 && value <= math.MaxInt32
	case types.BigInt:
		return true
	}
	return false
}
