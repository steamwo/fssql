package planner

import (
	"testing"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/function"
	"github.com/steamwo/fssql/internal/sql/binder"
)

func orderedWindow(id function.ID, frame string) *binder.BoundExpression {
	typ := types.LogicalType{ID: types.BigInt}
	w := &binder.BoundExpression{Kind: binder.BoundFunction, FunctionID: id, FunctionKind: function.Scalar, Type: typ,
		Children: []*binder.BoundExpression{{Kind: binder.BoundLiteral, Type: types.LogicalType{ID: types.Varchar}, Literal: "p=1;o=1;d=0;n=l;f=" + frame}}}
	if id == function.WindowSumID {
		w.Type = types.LogicalType{ID: types.HugeInt}
		w.Children = append(w.Children, &binder.BoundExpression{Kind: binder.BoundColumn, Type: typ, ColumnIndex: 2})
	}
	for _, index := range []int{0, 1} {
		w.Children = append(w.Children, &binder.BoundExpression{Kind: binder.BoundColumn, Type: typ, ColumnIndex: index})
	}
	return w
}

func rewriteOrderedWindows(t *testing.T, windows ...*binder.BoundExpression) *LogicalPlan {
	t.Helper()
	columns := []Column{{Name: "grp", Type: types.LogicalType{ID: types.BigInt}}, {Name: "id", Type: types.LogicalType{ID: types.BigInt}}, {Name: "amount", Type: types.LogicalType{ID: types.BigInt}}}
	project := &LogicalPlan{Kind: LogicalProject, Children: []*LogicalPlan{{Kind: LogicalScan, Output: columns}}, Projection: windows}
	for i, w := range windows {
		project.Output = append(project.Output, windowColumn(w, i))
	}
	plan, err := rewriteWindowProject(project)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func windowSortCount(plan *LogicalPlan) int {
	n := 0
	if plan.Kind == LogicalSort {
		n++
	}
	for _, child := range plan.Children {
		n += windowSortCount(child)
	}
	return n
}

func TestWindowSharesOrderingAcrossFunctionsAndFrames(t *testing.T) {
	plan := rewriteOrderedWindows(t, orderedWindow(function.WindowSumID, "rows:2"), orderedWindow(function.WindowCountID, "prefix1"), orderedWindow(function.WindowRankID, "none"))
	if n := windowSortCount(plan); n != 1 {
		t.Fatalf("sorts=%d want=1", n)
	}
	stage := plan.Children[0]
	if stage.Kind != LogicalProject || len(stage.Projection) != 6 || len(stage.Output) != 6 || stage.Children[0].Kind != LogicalSort {
		t.Fatalf("unexpected shared window stage: %+v", stage)
	}
	for i, replacement := range plan.Projection {
		if replacement.Kind != binder.BoundColumn || replacement.ColumnIndex != 3+i {
			t.Fatalf("window %d replacement=%+v", i, replacement)
		}
	}
}

func TestWindowKeepsIncompatibleOrdersSeparate(t *testing.T) {
	for _, variant := range []string{"direction", "nulls", "column", "partition", "computed", "volatile", "outer"} {
		t.Run(variant, func(t *testing.T) {
			a := orderedWindow(function.WindowSumID, "rows:2")
			b := orderedWindow(function.WindowCountID, "rows:2")
			switch variant {
			case "direction":
				b.Children[0].Literal = "p=1;o=1;d=1;n=l;f=rows:2"
			case "nulls":
				b.Children[0].Literal = "p=1;o=1;d=0;n=f;f=rows:2"
			case "column":
				b.Children[2].ColumnIndex = 2
			case "partition":
				b.Children[0].Literal = "p=0;o=2;d=00;n=ll;f=rows:2"
			case "computed", "volatile":
				for _, w := range []*binder.BoundExpression{a, b} {
					i := len(w.Children) - 1
					key := w.Children[i]
					if variant == "computed" {
						w.Children[i] = &binder.BoundExpression{Kind: binder.BoundUnary, Type: key.Type, Op: "-", Children: []*binder.BoundExpression{key}}
					} else {
						w.Children[i] = &binder.BoundExpression{Kind: binder.BoundFunction, Type: types.LogicalType{ID: types.Double}, FunctionID: function.RandomID, FunctionKind: function.Scalar}
					}
				}
			case "outer":
				a.Children[len(a.Children)-1].Depth = 1
				b.Children[len(b.Children)-1].Depth = 1
			}
			if n := windowSortCount(rewriteOrderedWindows(t, a, b)); n != 2 {
				t.Fatalf("sorts=%d want=2", n)
			}
		})
	}
}

func TestWindowDoesNotReuseOrderAcrossInterveningSort(t *testing.T) {
	a := orderedWindow(function.WindowRowNumberID, "none")
	b := orderedWindow(function.WindowRankID, "none")
	b.Children[0].Literal = "p=1;o=1;d=1;n=l;f=none"
	c := orderedWindow(function.WindowCountID, "rows:2")
	if n := windowSortCount(rewriteOrderedWindows(t, a, b, c)); n != 3 {
		t.Fatalf("sorts=%d want=3", n)
	}
}
