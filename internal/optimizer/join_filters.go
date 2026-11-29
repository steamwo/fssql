package optimizer

import (
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/planner"
	"github.com/steamwo/fssql/internal/sql/binder"
)

// Push only total, side-local predicates through INNER/CROSS joins. In
// particular, do not turn a filter on a null-extended side into an ON filter.
func pushJoinFilters(node *planner.LogicalPlan) *planner.LogicalPlan {
	for i, child := range node.Children {
		node.Children[i] = pushJoinFilters(child)
	}
	if node.Kind != planner.LogicalFilter {
		return node
	}
	child := node.Children[0]
	var terms []*binder.BoundExpression
	splitFilterTerms(node.Predicate, &terms)
	var residual *binder.BoundExpression
	for _, term := range terms {
		if safeJoinFilter(term) {
			if rewritten, ok := pushJoinPredicate(child, term); ok {
				child = rewritten
				continue
			}
		}
		residual = joinAnd(residual, term)
	}
	if residual == nil {
		return child
	}
	node.Children[0], node.Predicate = child, residual
	return node
}

// Traverse only row-preserving nodes with known expression provenance. A
// window, shared materialization, aggregate, sample or LIMIT is a barrier.
func pushJoinPredicate(node *planner.LogicalPlan, predicate *binder.BoundExpression) (*planner.LogicalPlan, bool) {
	switch node.Kind {
	case planner.LogicalProject:
		mapped, ok := filterThroughProject(node, predicate)
		if !ok {
			return node, false
		}
		child, ok := pushJoinPredicate(node.Children[0], mapped)
		if !ok {
			return node, false
		}
		node.Children[0] = child
		return node, true
	case planner.LogicalFilter:
		if !safeJoinFilter(node.Predicate) {
			return node, false
		}
		child, ok := pushJoinPredicate(node.Children[0], predicate)
		if !ok {
			return node, false
		}
		node.Children[0] = child
		return node, true
	case planner.LogicalJoin:
		if node.Join != planner.JoinInner && node.Join != planner.JoinCross {
			return node, false
		}
		left, right := node.Children[0], node.Children[1]
		lw := len(left.Output)
		if lw == 0 || len(node.Output) != lw+len(right.Output) {
			return node, false
		}
		indexes := map[int]struct{}{}
		collectBoundColumnIndexes(predicate, indexes)
		side := -1
		for index := range indexes {
			current := 0
			if index >= lw {
				current = 1
			}
			if index < 0 || index >= len(node.Output) || (side != -1 && side != current) {
				return node, false
			}
			side = current
		}
		if side < 0 {
			return node, false
		}
		if side == 1 {
			predicate = remapJoinExpr(predicate, func(i int) int { return i - lw })
		}
		input := node.Children[side]
		// Continue through another INNER join when possible.
		if rewritten, ok := pushJoinPredicate(input, predicate); ok {
			node.Children[side] = rewritten
		} else {
			node.Children[side] = insertJoinFilter(input, predicate)
		}
		return node, true
	}
	return node, false
}

func insertJoinFilter(node *planner.LogicalPlan, predicate *binder.BoundExpression) *planner.LogicalPlan {
	if node.Kind == planner.LogicalProject {
		if mapped, ok := filterThroughProject(node, predicate); ok {
			node.Children[0] = insertJoinFilter(node.Children[0], mapped)
			return node
		}
	}
	if node.Kind == planner.LogicalFilter && safeJoinFilter(node.Predicate) {
		return insertJoinFilter(node.Children[0], joinAnd(node.Predicate, predicate))
	}
	return &planner.LogicalPlan{Kind: planner.LogicalFilter, Children: []*planner.LogicalPlan{node}, Output: append([]planner.Column(nil), node.Output...), Predicate: predicate}
}

func filterThroughProject(node *planner.LogicalPlan, predicate *binder.BoundExpression) (*binder.BoundExpression, bool) {
	// Do not cross window functions or expressions whose evaluation domain is
	// unknown (including user functions). Arithmetic/casts preserve row count.
	for _, expr := range node.Projection {
		if !plainProjectExpression(expr) {
			return nil, false
		}
	}
	needed := map[int]struct{}{}
	collectBoundColumnIndexes(predicate, needed)
	for i := range needed {
		if i < 0 || i >= len(node.Projection) || node.Projection[i].Kind != binder.BoundColumn {
			return nil, false
		}
	}
	return remapJoinExpr(predicate, func(i int) int { return node.Projection[i].ColumnIndex }), true
}

func plainProjectExpression(e *binder.BoundExpression) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case binder.BoundColumn, binder.BoundLiteral, binder.BoundNull, binder.BoundUnary, binder.BoundBinary, binder.BoundCast, binder.BoundIsNull:
	default:
		return false
	}
	for _, c := range e.Children {
		if !plainProjectExpression(c) {
			return false
		}
	}
	return true
}

func safeJoinFilter(e *binder.BoundExpression) bool {
	if e == nil {
		return false
	}
	if e.Kind == binder.BoundIsNull && len(e.Children) == 1 {
		return safeFilterOperand(e.Children[0])
	}
	if e.Kind == binder.BoundUnary && e.Op == "NOT" && len(e.Children) == 1 {
		return safeJoinFilter(e.Children[0])
	}
	if e.Kind != binder.BoundBinary || len(e.Children) != 2 {
		return false
	}
	switch e.Op {
	case "AND", "OR":
		return safeJoinFilter(e.Children[0]) && safeJoinFilter(e.Children[1])
	case "=", "!=", "<>", "<", ">", "<=", ">=":
		return safeFilterOperand(e.Children[0]) && safeFilterOperand(e.Children[1])
	}
	return false
}

func safeFilterOperand(e *binder.BoundExpression) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case binder.BoundColumn, binder.BoundLiteral, binder.BoundNull:
		return true
	case binder.BoundCast:
		if len(e.Children) != 1 || !safeFilterOperand(e.Children[0]) {
			return false
		}
		from, to := e.Children[0].Type, e.Type
		if from.Same(to) {
			return true
		}
		// Widening signed integer casts cannot introduce conversion errors.
		return !from.Unsigned && !to.Unsigned && from.ID >= types.TinyInt && from.ID <= types.BigInt && to.ID >= from.ID && to.ID <= types.BigInt
	}
	return false
}

func splitFilterTerms(e *binder.BoundExpression, out *[]*binder.BoundExpression) {
	if e.Kind == binder.BoundBinary && e.Op == "AND" && len(e.Children) == 2 {
		splitFilterTerms(e.Children[0], out)
		splitFilterTerms(e.Children[1], out)
		return
	}
	*out = append(*out, e)
}
