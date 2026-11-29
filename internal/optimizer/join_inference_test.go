package optimizer

import (
	"context"
	"math"
	"strconv"
	"testing"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/planner"
	"github.com/steamwo/fssql/internal/sql/binder"
)

func inferredAffineFixture(offset int64, bounded bool) *planner.LogicalPlan {
	join := filterJoinFixture(planner.JoinInner)
	left, right := join.Children[0], join.Children[1]
	join.Children[0] = &planner.LogicalPlan{Kind: planner.LogicalFilter, Children: []*planner.LogicalPlan{left}, Output: left.Output, Predicate: filterJoinPredicate(0)}
	if bounded {
		pred := filterJoinPredicate(0)
		pred.Children[1].Literal = "1000000"
		right = &planner.LogicalPlan{Kind: planner.LogicalFilter, Children: []*planner.LogicalPlan{right}, Output: right.Output, Predicate: pred}
	}
	bigint := types.LogicalType{ID: types.BigInt}
	id := &binder.BoundExpression{Kind: binder.BoundColumn, ColumnIndex: 0, Type: bigint, Nullable: true}
	expr := &binder.BoundExpression{Kind: binder.BoundBinary, Op: "+", Type: bigint, Nullable: true, Children: []*binder.BoundExpression{id, {Kind: binder.BoundLiteral, Type: bigint, Literal: strconv.FormatInt(offset, 10)}}}
	key := planner.Column{Name: "key", Type: bigint, Nullable: true}
	right = &planner.LogicalPlan{Kind: planner.LogicalProject, Children: []*planner.LogicalPlan{right}, Output: append(append([]planner.Column(nil), right.Output...), key), Projection: []*binder.BoundExpression{id, expr}}
	join.Children[1] = right
	join.Output = append(append([]planner.Column(nil), left.Output...), right.Output...)
	join.Predicate.Children[1].ColumnIndex = 2
	return join
}
func scanHasIntegerFilter(root *planner.PhysicalPlan, index int, want integerKeyFilter) bool {
	if root.Kind == planner.PhysicalScan {
		for _, pred := range root.Scan.Pushdown.Filters {
			var terms []*binder.BoundExpression
			splitFilterTerms(pred, &terms)
			for _, term := range terms {
				if col, f, ok := integerPredicate(term); ok && col == index && f == want {
					return true
				}
			}
		}
	}
	for _, c := range root.Children {
		if scanHasIntegerFilter(c, index, want) {
			return true
		}
	}
	return false
}
func TestInnerJoinInferenceReachesScanThroughSafeAffineKey(t *testing.T) {
	for _, offset := range []int64{1, -1} {
		logical := inferredAffineFixture(offset, true)
		if offset < 0 {
			// A negative offset also needs a lower bound proving no underflow.
			filter := logical.Children[1].Children[0]
			lower := filterJoinPredicate(0)
			lower.Op = ">="
			lower.Children[1].Literal = "0"
			filter.Predicate = joinAnd(filter.Predicate, lower)
		}
		physical, err := (&Optimizer{}).Optimize(context.Background(), logical)
		if err != nil {
			t.Fatal(err)
		}
		if !scanHasIntegerFilter(physical.Children[1], 0, integerKeyFilter{"<", 100 - offset}) {
			t.Fatalf("offset %d inferred scan bound missing", offset)
		}
		// Optimizer cannot mutate the caller's bound expressions.
		if logical.Children[1].Children[0].Predicate.Children[0].ColumnIndex != 0 && offset > 0 {
			t.Fatal("input expression mutated")
		}
	}
}
func TestJoinInferencePreservesOverflowAndProjectionErrors(t *testing.T) {
	for _, extraError := range []bool{false, true} {
		logical := inferredAffineFixture(1, extraError)
		if extraError {
			project := logical.Children[1]
			bad := &binder.BoundExpression{Kind: binder.BoundCast, Type: types.LogicalType{ID: types.BigInt}, Children: []*binder.BoundExpression{{Kind: binder.BoundLiteral, Type: types.LogicalType{ID: types.Varchar}, Literal: "bad"}}}
			project.Projection = append(project.Projection, bad)
			project.Output = append(project.Output, planner.Column{Name: "bad", Type: bad.Type})
			logical.Output = append(logical.Output, project.Output[len(project.Output)-1])
		}
		physical, err := (&Optimizer{}).Optimize(context.Background(), logical)
		if err != nil {
			t.Fatal(err)
		}
		right := physical.Children[1]
		if right.Kind != planner.PhysicalFilter || right.Children[0].Kind != planner.PhysicalProject {
			t.Fatal("filter hid a potentially failing projection")
		}
		if scanHasIntegerFilter(right, 0, integerKeyFilter{"<", 99}) {
			t.Fatal("unproven arithmetic was inverted")
		}
	}
}
func TestJoinInferenceDoesNotCrossOuterJoinsOrLimit(t *testing.T) {
	for _, kind := range []planner.JoinType{planner.JoinLeft, planner.JoinRight, planner.JoinFull, planner.JoinSemi, planner.JoinAnti} {
		plan := inferredAffineFixture(1, true)
		plan.Join = kind
		if kind == planner.JoinSemi || kind == planner.JoinAnti {
			plan.Output = plan.Children[0].Output
		}
		physical, err := (&Optimizer{}).Optimize(context.Background(), plan)
		if err != nil {
			t.Fatal(err)
		}
		if scanHasIntegerFilter(physical.Children[1], 0, integerKeyFilter{"<", 99}) {
			t.Fatalf("outer/semi/anti kind %v inferred an invalid constraint", kind)
		}
	}
	plan := filterJoinFixture(planner.JoinInner)
	left := plan.Children[0]
	plan.Children[0] = &planner.LogicalPlan{Kind: planner.LogicalFilter, Children: []*planner.LogicalPlan{left}, Output: left.Output, Predicate: filterJoinPredicate(0)}
	right := plan.Children[1]
	plan.Children[1] = &planner.LogicalPlan{Kind: planner.LogicalLimit, Children: []*planner.LogicalPlan{right}, Output: right.Output, Limit: 10}
	physical, err := (&Optimizer{}).Optimize(context.Background(), plan)
	if err != nil {
		t.Fatal(err)
	}
	if physical.Children[1].Kind != planner.PhysicalFilter || physical.Children[1].Children[0].Kind != planner.PhysicalLimit || scanHasIntegerFilter(physical.Children[1], 0, integerKeyFilter{"<", 100}) {
		t.Fatal("inferred filter crossed LIMIT")
	}
}
func TestJoinInferenceIntegerBoundaries(t *testing.T) {
	for _, tc := range []struct {
		a, b     int64
		add, sub bool
	}{
		{math.MaxInt64, 1, false, true}, {math.MinInt64, -1, false, true},
		{0, math.MinInt64, true, false}, {-1, math.MinInt64, false, true},
		{math.MaxInt64, math.MaxInt64, false, true},
	} {
		if _, ok := addKeyInteger(tc.a, tc.b); ok != tc.add {
			t.Fatalf("add overflow guard %d %d", tc.a, tc.b)
		}
		if _, ok := subtractKeyInteger(tc.a, tc.b); ok != tc.sub {
			t.Fatalf("subtract overflow guard %d %d", tc.a, tc.b)
		}
	}
	// Inverting a safe x+1 predicate at MIN_INT cannot create an out-of-range literal.
	project := inferredAffineFixture(1, true).Children[1]
	col := &binder.BoundExpression{Kind: binder.BoundColumn, ColumnIndex: 1, Type: types.LogicalType{ID: types.BigInt}}
	pred := makeIntegerKeyFilter(col, integerKeyFilter{"<", math.MinInt64})
	if _, ok := mapInferredPredicate(project, pred); ok {
		t.Fatal("out-of-range literal introduced")
	}
}
