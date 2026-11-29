package optimizer

import (
	"context"
	"testing"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/function"
	"github.com/steamwo/fssql/internal/planner"
	"github.com/steamwo/fssql/internal/sql/binder"
)

func filterJoinFixture(kind planner.JoinType) *planner.LogicalPlan {
	col := planner.Column{Name: "id", Type: types.LogicalType{ID: types.BigInt}}
	left, _ := testScan("filter-left", 1000)
	right, _ := testScan("filter-right", 1000)
	left.Output = []planner.Column{col}
	right.Output = []planner.Column{col}
	eq := &binder.BoundExpression{Kind: binder.BoundBinary, Op: "=", Type: types.LogicalType{ID: types.Boolean}, Children: []*binder.BoundExpression{
		{Kind: binder.BoundColumn, ColumnIndex: 0, Type: col.Type}, {Kind: binder.BoundColumn, ColumnIndex: 1, Type: col.Type},
	}}
	return &planner.LogicalPlan{Kind: planner.LogicalJoin, Join: kind, Children: []*planner.LogicalPlan{left, right}, Output: []planner.Column{col, col}, Predicate: eq}
}
func filterJoinPredicate(index int) *binder.BoundExpression {
	return &binder.BoundExpression{Kind: binder.BoundBinary, Op: "<", Type: types.LogicalType{ID: types.Boolean}, Children: []*binder.BoundExpression{
		{Kind: binder.BoundColumn, ColumnIndex: index, Type: types.LogicalType{ID: types.BigInt}},
		{Kind: binder.BoundLiteral, Literal: "100", Type: types.LogicalType{ID: types.BigInt}},
	}}
}
func TestInnerJoinFilterPushesEachSideAndRemapsProjection(t *testing.T) {
	join := filterJoinFixture(planner.JoinInner)
	// Swap the visible columns, as a derived table can do.
	project := &planner.LogicalPlan{Kind: planner.LogicalProject, Children: []*planner.LogicalPlan{join}, Output: join.Output, Projection: []*binder.BoundExpression{
		{Kind: binder.BoundColumn, ColumnIndex: 1, Type: join.Output[1].Type}, {Kind: binder.BoundColumn, ColumnIndex: 0, Type: join.Output[0].Type},
	}}
	filter := &planner.LogicalPlan{Kind: planner.LogicalFilter, Children: []*planner.LogicalPlan{project}, Output: project.Output, Predicate: joinAnd(filterJoinPredicate(0), filterJoinPredicate(1))}
	physical, err := (&Optimizer{}).Optimize(context.Background(), filter)
	if err != nil {
		t.Fatal(err)
	}
	if physical.Kind != planner.PhysicalProject {
		t.Fatal("side filters remain above projection")
	}
	physicalJoin := physical.Children[0]
	if physicalJoin.Kind != planner.PhysicalHashJoin {
		t.Fatal("hash join lost")
	}
	for i, child := range physicalJoin.Children {
		if child.Kind != planner.PhysicalFilter || child.Predicate.Children[0].ColumnIndex != 0 {
			t.Fatalf("side %d filter not remapped: %+v", i, child)
		}
		if len(child.Children[0].Scan.Pushdown.Filters) != 1 {
			t.Fatalf("side %d scan filter missing", i)
		}
	}
}
func TestJoinFilterPreservesSemanticBarriers(t *testing.T) {
	for _, barrier := range []string{"left", "right", "full", "window", "limit", "volatile"} {
		t.Run(barrier, func(t *testing.T) {
			join := filterJoinFixture(planner.JoinInner)
			var input *planner.LogicalPlan = join
			pred := filterJoinPredicate(1)
			switch barrier {
			case "left":
				join.Join = planner.JoinLeft
			case "right":
				join.Join = planner.JoinRight
			case "full":
				join.Join = planner.JoinFull
			case "window":
				input = &planner.LogicalPlan{Kind: planner.LogicalProject, Children: []*planner.LogicalPlan{join}, Output: join.Output, Projection: []*binder.BoundExpression{{Kind: binder.BoundColumn, ColumnIndex: 0}, {Kind: binder.BoundFunction, FunctionID: function.WindowRowNumberID}}}
			case "limit":
				input = &planner.LogicalPlan{Kind: planner.LogicalLimit, Children: []*planner.LogicalPlan{join}, Output: join.Output, Limit: 3}
			case "volatile":
				pred.Children[1] = &binder.BoundExpression{Kind: binder.BoundFunction, FunctionID: function.RandomID}
			}
			filter := &planner.LogicalPlan{Kind: planner.LogicalFilter, Children: []*planner.LogicalPlan{input}, Output: input.Output, Predicate: pred}
			got := pushJoinFilters(filter)
			if got != filter || join.Children[0].Kind != planner.LogicalScan || join.Children[1].Kind != planner.LogicalScan {
				t.Fatal("filter crossed a semantic barrier")
			}
		})
	}
}

func TestComputedProjectionKeepsKeyInputsAndPrunesUnusedPayload(t *testing.T) {
	for _, keepErrorInput := range []bool{false, true} {
		scan, _ := testScan("computed-key-projection", 1000)
		bigint := types.LogicalType{ID: types.BigInt}
		scan.Output = []planner.Column{{Name: "id", Type: bigint}, {Name: "payload", Type: types.LogicalType{ID: types.Varchar}}}
		id := &binder.BoundExpression{Kind: binder.BoundColumn, ColumnIndex: 0, Type: bigint}
		payload := &binder.BoundExpression{Kind: binder.BoundColumn, ColumnIndex: 1, Type: scan.Output[1].Type}
		key := &binder.BoundExpression{Kind: binder.BoundBinary, Op: "+", Type: bigint, Children: []*binder.BoundExpression{id, {Kind: binder.BoundLiteral, Literal: "1", Type: bigint}}}
		projection := []*binder.BoundExpression{id, payload, key}
		if keepErrorInput {
			projection[1] = &binder.BoundExpression{Kind: binder.BoundCast, Type: bigint, Children: []*binder.BoundExpression{payload}}
		}
		inner := &planner.LogicalPlan{Kind: planner.LogicalProject, Children: []*planner.LogicalPlan{scan}, Output: []planner.Column{scan.Output[0], scan.Output[1], {Name: "key", Type: bigint}}, Projection: projection}
		outer := &planner.LogicalPlan{Kind: planner.LogicalProject, Children: []*planner.LogicalPlan{inner}, Output: []planner.Column{{Name: "key", Type: bigint}}, Projection: []*binder.BoundExpression{{Kind: binder.BoundColumn, ColumnIndex: 2, Type: bigint}}}
		physical, err := (&Optimizer{}).Optimize(context.Background(), outer)
		if err != nil {
			t.Fatal(err)
		}
		got := physical.Children[0].Children[0].Scan.Pushdown.Projection
		want := 1
		if keepErrorInput {
			want = 2
		}
		if len(got) != want || got[0] != 0 {
			t.Fatalf("retain error input=%v projection=%v", keepErrorInput, got)
		}
	}
}
