package optimizer

import (
	"math"
	"strconv"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/planner"
	"github.com/steamwo/fssql/internal/sql/binder"
)

type integerKeyFilter struct {
	op    string
	value int64
}

// INNER equality makes integer key predicates valid on either input. Keep
// predicates as executable filters; scan adapters may decline metadata pruning.
// Snapshot both sides before adding filters to avoid self-reinforcing rewrites.
func inferJoinFilters(node *planner.LogicalPlan) *planner.LogicalPlan {
	for i, c := range node.Children {
		node.Children[i] = inferJoinFilters(c)
	}
	if node.Kind != planner.LogicalJoin || node.Join != planner.JoinInner {
		return node
	}
	left, right := node.Children[0], node.Children[1]
	keys, err := planner.ExtractHashJoinKeys(node.Predicate, len(left.Output), len(right.Output))
	if err != nil || keys.NullsEqual {
		return node
	}
	for i, lkey := range keys.Left {
		rkey := keys.Right[i]
		lt, rt := left.Output[lkey].Type, right.Output[rkey].Type
		if !signedKeyType(lt) || !lt.Same(rt) {
			continue
		}
		lp, rp := inputKeyFilters(left, lkey), inputKeyFilters(right, rkey)
		left = transferKeyFilters(left, lkey, rp, lp)
		right = transferKeyFilters(right, rkey, lp, rp)
	}
	node.Children[0], node.Children[1] = left, right
	return node
}

func transferKeyFilters(input *planner.LogicalPlan, key int, incoming, existing []integerKeyFilter) *planner.LogicalPlan {
	seen := make(map[integerKeyFilter]bool, len(existing)+len(incoming))
	for _, f := range existing {
		seen[f] = true
	}
	var predicate *binder.BoundExpression
	for _, f := range incoming {
		if seen[f] {
			continue
		}
		seen[f] = true
		col := &binder.BoundExpression{Kind: binder.BoundColumn, ColumnIndex: key, Type: input.Output[key].Type, Nullable: input.Output[key].Nullable}
		predicate = joinAnd(predicate, makeIntegerKeyFilter(col, f))
	}
	if predicate != nil {
		return insertInferredFilter(input, predicate)
	}
	return input
}

func inputKeyFilters(input *planner.LogicalPlan, key int) []integerKeyFilter {
	var result []integerKeyFilter
	for input != nil && key >= 0 && key < len(input.Output) && len(result) < 64 {
		switch input.Kind {
		case planner.LogicalFilter:
			var terms []*binder.BoundExpression
			splitFilterTerms(input.Predicate, &terms)
			for _, term := range terms {
				if index, f, ok := integerPredicate(term); ok && index == key {
					result = append(result, f)
					if len(result) == 64 {
						return result
					}
				}
			}
		case planner.LogicalProject:
			if key >= len(input.Projection) || !inferenceProjectSafe(input) || input.Projection[key].Kind != binder.BoundColumn {
				return result
			}
			key = input.Projection[key].ColumnIndex
		default:
			return result
		}
		if len(input.Children) != 1 {
			return result
		}
		input = input.Children[0]
	}
	return result
}

func insertInferredFilter(input *planner.LogicalPlan, predicate *binder.BoundExpression) *planner.LogicalPlan {
	if input.Kind == planner.LogicalProject && inferenceProjectSafe(input) {
		if mapped, ok := mapInferredPredicate(input, predicate); ok {
			input.Children[0] = insertInferredFilter(input.Children[0], mapped)
			return input
		}
	}
	if input.Kind == planner.LogicalFilter && safeJoinFilter(input.Predicate) {
		return insertInferredFilter(input.Children[0], joinAnd(input.Predicate, predicate))
	}
	return &planner.LogicalPlan{Kind: planner.LogicalFilter, Children: []*planner.LogicalPlan{input}, Output: append([]planner.Column(nil), input.Output...), Predicate: predicate}
}

// Unknown functions, windows and potentially failing computations are barriers.
// A new filter must not hide an error from an existing computed projection.
func inferenceProjectSafe(input *planner.LogicalPlan) bool {
	if len(input.Children) != 1 {
		return false
	}
	for _, e := range input.Projection {
		if safeFilterOperand(e) {
			continue
		}
		if _, _, ok := safeAffineKey(input.Children[0], e); !ok {
			return false
		}
	}
	return true
}

func mapInferredPredicate(project *planner.LogicalPlan, predicate *binder.BoundExpression) (*binder.BoundExpression, bool) {
	var terms []*binder.BoundExpression
	splitFilterTerms(predicate, &terms)
	var mapped *binder.BoundExpression
	for _, term := range terms {
		index, f, ok := integerPredicate(term)
		if !ok || index >= len(project.Projection) {
			return nil, false
		}
		e := project.Projection[index]
		var col *binder.BoundExpression
		if e.Kind == binder.BoundColumn {
			col = e
		} else {
			var offset int64
			col, offset, ok = safeAffineKey(project.Children[0], e)
			if !ok {
				return nil, false
			}
			f.value, ok = subtractKeyInteger(f.value, offset)
			if !ok || !rangeIntegerFits(f.value, col.Type.ID) {
				return nil, false
			}
		}
		mapped = joinAnd(mapped, makeIntegerKeyFilter(col, f))
	}
	return mapped, true
}

func integerPredicate(e *binder.BoundExpression) (int, integerKeyFilter, bool) {
	if e == nil || e.Kind != binder.BoundBinary || len(e.Children) != 2 {
		return 0, integerKeyFilter{}, false
	}
	op := e.Op
	switch op {
	case "=", "<", ">", "<=", ">=", "!=", "<>":
	default:
		return 0, integerKeyFilter{}, false
	}
	a, b := e.Children[0], e.Children[1]
	if b.Kind == binder.BoundColumn {
		a, b = b, a
		switch op {
		case "<":
			op = ">"
		case ">":
			op = "<"
		case "<=":
			op = ">="
		case ">=":
			op = "<="
		}
	}
	if a.Kind != binder.BoundColumn || a.ColumnIndex < 0 || !signedKeyType(a.Type) || !a.Type.Same(b.Type) {
		return 0, integerKeyFilter{}, false
	}
	value, known, null := constantRangeInteger(b)
	return a.ColumnIndex, integerKeyFilter{op, value}, known && !null
}

func makeIntegerKeyFilter(col *binder.BoundExpression, f integerKeyFilter) *binder.BoundExpression {
	copyCol := *col
	return &binder.BoundExpression{Kind: binder.BoundBinary, Op: f.op, Type: types.LogicalType{ID: types.Boolean}, Nullable: col.Nullable, Children: []*binder.BoundExpression{&copyCol, {Kind: binder.BoundLiteral, Type: col.Type, Literal: strconv.FormatInt(f.value, 10)}}}
}

func signedKeyType(t types.LogicalType) bool {
	return !t.Unsigned && !t.NullType && t.ID >= types.TinyInt && t.ID <= types.BigInt
}

// Recognize x+c, c+x and x-c, without algebraically moving an operation that
// can overflow on any input row. Only the original integer type is supported.
func safeAffineKey(input *planner.LogicalPlan, e *binder.BoundExpression) (*binder.BoundExpression, int64, bool) {
	if e == nil || e.Kind != binder.BoundBinary || len(e.Children) != 2 || (e.Op != "+" && e.Op != "-") || !signedKeyType(e.Type) {
		return nil, 0, false
	}
	a, b := e.Children[0], e.Children[1]
	if e.Op == "+" && b.Kind == binder.BoundColumn {
		a, b = b, a
	}
	if a.Kind != binder.BoundColumn || !a.Type.Same(e.Type) || !b.Type.Same(e.Type) {
		return nil, 0, false
	}
	offset, known, null := constantRangeInteger(b)
	if !known || null {
		return nil, 0, false
	}
	if e.Op == "-" {
		if offset == math.MinInt64 {
			return nil, 0, false
		}
		offset = -offset
	}
	lo, hi := inputIntegerBounds(input, a.ColumnIndex)
	if lo > hi {
		return a, offset, true
	}
	low, ok := addKeyInteger(lo, offset)
	if !ok || !rangeIntegerFits(low, e.Type.ID) {
		return nil, 0, false
	}
	high, ok := addKeyInteger(hi, offset)
	if !ok || !rangeIntegerFits(high, e.Type.ID) {
		return nil, 0, false
	}
	return a, offset, true
}

func inputIntegerBounds(input *planner.LogicalPlan, index int) (int64, int64) {
	if index < 0 || index >= len(input.Output) || !signedKeyType(input.Output[index].Type) {
		return math.MinInt64, math.MaxInt64
	}
	lo, hi := signedKeyBounds(input.Output[index].Type.ID)
	switch input.Kind {
	case planner.LogicalProject:
		if index < len(input.Projection) {
			e := input.Projection[index]
			if e.Kind == binder.BoundColumn && len(input.Children) == 1 {
				return inputIntegerBounds(input.Children[0], e.ColumnIndex)
			}
			if v, known, null := constantRangeInteger(e); known && !null {
				return v, v
			}
		}
	case planner.LogicalFilter:
		lo, hi = inputIntegerBounds(input.Children[0], index)
		var terms []*binder.BoundExpression
		splitFilterTerms(input.Predicate, &terms)
		for _, term := range terms {
			col, f, ok := integerPredicate(term)
			if !ok || col != index {
				continue
			}
			switch f.op {
			case "=":
				lo = max(lo, f.value)
				hi = min(hi, f.value)
			case "<":
				if f.value == math.MinInt64 {
					return 1, 0
				}
				hi = min(hi, f.value-1)
			case "<=":
				hi = min(hi, f.value)
			case ">":
				if f.value == math.MaxInt64 {
					return 1, 0
				}
				lo = max(lo, f.value+1)
			case ">=":
				lo = max(lo, f.value)
			}
		}
	}
	return lo, hi
}

func signedKeyBounds(id types.LogicalTypeID) (int64, int64) {
	switch id {
	case types.TinyInt:
		return math.MinInt8, math.MaxInt8
	case types.SmallInt:
		return math.MinInt16, math.MaxInt16
	case types.Integer:
		return math.MinInt32, math.MaxInt32
	default:
		return math.MinInt64, math.MaxInt64
	}
}
func addKeyInteger(a, b int64) (int64, bool) {
	if b > 0 && a > math.MaxInt64-b || b < 0 && a < math.MinInt64-b {
		return 0, false
	}
	return a + b, true
}
func subtractKeyInteger(a, b int64) (int64, bool) {
	if b > 0 && a < math.MinInt64+b || b < 0 && a > math.MaxInt64+b {
		return 0, false
	}
	return a - b, true
}
