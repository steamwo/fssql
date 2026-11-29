package planner

import (
	"context"

	"github.com/steamwo/fssql/internal/sql/binder"
)

// planExpressionJoin materializes side-local scalar keys before hashing. The
// final projection restores the bound schema so hidden keys never shift a
// parent's column indexes (including SEMI/ANTI and null-extended outer joins).
func (p *QueryPlanner) planExpressionJoin(ctx context.Context, relation *binder.BoundRelation) (*LogicalPlan, bool, error) {
	lw, rw := len(relation.Children[0].Columns), len(relation.Children[1].Columns)
	var terms []*binder.BoundExpression
	splitJoinTerms(relation.Condition, &terms)
	type key struct{ equality, left, right *binder.BoundExpression }
	var keys []key
	var residual *binder.BoundExpression
	computed := false
	for _, term := range terms {
		if !joinKeyScalar(term) {
			return nil, false, nil
		}
		if term.Kind == binder.BoundBinary && term.Op == "=" && len(term.Children) == 2 {
			a, b := term.Children[0], term.Children[1]
			sa, sb := joinExpressionSide(a, lw, rw), joinExpressionSide(b, lw, rw)
			if sa == 2 && sb == 1 {
				a, b = b, a
				sa, sb = sb, sa
			}
			if sa == 1 && sb == 2 {
				keys = append(keys, key{term, a, b})
				computed = computed || a.Kind != binder.BoundColumn || b.Kind != binder.BoundColumn
				continue
			}
		}
		if residual == nil {
			residual = term
		} else {
			residual = andExpression(residual, term)
		}
	}
	kind, err := plannerJoinType(relation.Join)
	if err != nil {
		return nil, false, err
	}
	// Residual outer predicates need preserved-side completion, not a post-join filter.
	if !computed || len(keys) == 0 || (residual != nil && kind != JoinInner) {
		return nil, false, nil
	}
	left, err := p.planRelation(ctx, relation.Children[0])
	if err != nil {
		return nil, false, err
	}
	right, err := p.planRelation(ctx, relation.Children[1])
	if err != nil {
		return nil, false, err
	}
	leftIndexes, rightIndexes := make([]int, len(keys)), make([]int, len(keys))
	for i, k := range keys {
		if k.left.Kind == binder.BoundColumn {
			leftIndexes[i] = k.left.ColumnIndex
		} else {
			var indexes []int
			left, indexes = appendSubqueryValues(left, []*binder.BoundExpression{k.left})
			leftIndexes[i] = indexes[0]
		}
		if k.right.Kind == binder.BoundColumn {
			rightIndexes[i] = k.right.ColumnIndex - lw
		} else {
			var indexes []int
			value := remapJoinKey(k.right, func(index int) int { return index - lw })
			right, indexes = appendSubqueryValues(right, []*binder.BoundExpression{value})
			rightIndexes[i] = indexes[0]
		}
	}
	var predicate *binder.BoundExpression
	for i, k := range keys {
		eq := *k.equality
		r := subqueryColumn(right.Output, rightIndexes[i])
		r.ColumnIndex += len(left.Output)
		eq.Children = []*binder.BoundExpression{subqueryColumn(left.Output, leftIndexes[i]), r}
		if predicate == nil {
			predicate = &eq
		} else {
			predicate = andExpression(predicate, &eq)
		}
	}
	output := clonePlannerColumns(left.Output)
	if kind == JoinRight || kind == JoinFull {
		for i := range output {
			output[i].Nullable = true
		}
	}
	if kind != JoinSemi && kind != JoinAnti {
		for _, c := range right.Output {
			if kind == JoinLeft || kind == JoinFull {
				c.Nullable = true
			}
			output = append(output, c)
		}
	}
	joined := &LogicalPlan{Kind: LogicalJoin, Join: kind, Children: []*LogicalPlan{left, right}, Output: output, Predicate: predicate}
	columns := relationColumnsToPlanner(relation.Columns)
	indexes := make([]int, len(columns))
	for i := range indexes {
		indexes[i] = i
		if i >= lw {
			indexes[i] = len(left.Output) + i - lw
		}
	}
	result := domainSelect(joined, columns, indexes)
	if residual != nil {
		result = &LogicalPlan{Kind: LogicalFilter, Children: []*LogicalPlan{result}, Output: clonePlannerColumns(columns), Predicate: residual}
	}
	return result, true, nil
}

func splitJoinTerms(e *binder.BoundExpression, out *[]*binder.BoundExpression) {
	if e != nil && e.Kind == binder.BoundBinary && e.Op == "AND" && len(e.Children) == 2 {
		splitJoinTerms(e.Children[0], out)
		splitJoinTerms(e.Children[1], out)
		return
	}
	*out = append(*out, e)
}

// Functions lack volatility metadata. Keep UDFs, random(), windows, subqueries
// and runtime constants in their original evaluation domain.
func joinKeyScalar(e *binder.BoundExpression) bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case binder.BoundColumn, binder.BoundLiteral, binder.BoundNull:
	case binder.BoundUnary, binder.BoundBinary, binder.BoundCast, binder.BoundIsNull:
	default:
		return false
	}
	for _, child := range e.Children {
		if !joinKeyScalar(child) {
			return false
		}
	}
	return true
}

// 0=constant, 1=left, 2=right, 3=mixed/invalid.
func joinExpressionSide(e *binder.BoundExpression, left, right int) int {
	if e.Kind == binder.BoundColumn {
		if e.ColumnIndex >= 0 && e.ColumnIndex < left {
			return 1
		}
		if e.ColumnIndex >= left && e.ColumnIndex < left+right {
			return 2
		}
		return 3
	}
	side := 0
	for _, child := range e.Children {
		side |= joinExpressionSide(child, left, right)
	}
	return side
}

func remapJoinKey(e *binder.BoundExpression, index func(int) int) *binder.BoundExpression {
	out := *e
	if e.Kind == binder.BoundColumn {
		out.ColumnIndex = index(e.ColumnIndex)
	}
	out.Children = make([]*binder.BoundExpression, len(e.Children))
	for i, child := range e.Children {
		out.Children[i] = remapJoinKey(child, index)
	}
	return &out
}
