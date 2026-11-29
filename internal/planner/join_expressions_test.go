package planner

import (
	"context"
	"testing"

	"github.com/steamwo/fssql/internal/function"
	"github.com/steamwo/fssql/internal/sql/ast"
	"github.com/steamwo/fssql/internal/sql/binder"
	"github.com/steamwo/fssql/internal/sql/parser"
)

func expressionJoinPlan(t *testing.T, sql string) *LogicalPlan {
	t.Helper()
	statement, err := parser.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	functions := function.NewQueryCatalog()
	bound, err := binder.NewQueryBinder(functions, nil, nil, sql).BindSelect(context.Background(), statement.(*ast.SelectStmt))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := NewQueryPlanner(functions, nil).PlanStable(context.Background(), bound)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func TestExpressionJoinUsesHashableKeysAndRestoresSchema(t *testing.T) {
	for _, join := range []string{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "SEMI JOIN", "ANTI JOIN"} {
		t.Run(join, func(t *testing.T) {
			projection := "l.id,r.id"
			width := 2
			if join == "SEMI JOIN" || join == "ANTI JOIN" {
				projection = "l.id"
				width = 1
			}
			sql := "SELECT " + projection + " FROM (SELECT CAST(1 AS BIGINT) id) l " + join + " (SELECT CAST(0 AS BIGINT) id) r ON l.id+1=r.id+2"
			plan := expressionJoinPlan(t, sql)
			if len(plan.Output) != width {
				t.Fatalf("visible width=%d", len(plan.Output))
			}
			var visit func(*LogicalPlan)
			joins := 0
			visit = func(p *LogicalPlan) {
				if p.Kind == LogicalJoin {
					joins++
					if p.Join == JoinCross {
						t.Fatal("computed equality degraded to CROSS")
					}
					if _, err := ExtractHashJoinKeys(p.Predicate, len(p.Children[0].Output), len(p.Children[1].Output)); err != nil {
						t.Fatal(err)
					}
				}
				for _, child := range p.Children {
					visit(child)
				}
			}
			visit(plan)
			if joins != 1 {
				t.Fatalf("joins=%d", joins)
			}
		})
	}
}

func TestExpressionJoinConjunctionKeepsResidualAndColumnOrder(t *testing.T) {
	plan := expressionJoinPlan(t, `SELECT l.id,l.g,r.id,r.g FROM
 (SELECT CAST(1 AS BIGINT) id, 2 g) l JOIN
 (SELECT CAST(0 AS BIGINT) id, 2 g) r
 ON r.id+1=l.id AND l.g=r.g AND r.id>=0`)
	var hash, residual bool
	var visit func(*LogicalPlan)
	visit = func(p *LogicalPlan) {
		if p.Kind == LogicalJoin {
			keys, err := ExtractHashJoinKeys(p.Predicate, len(p.Children[0].Output), len(p.Children[1].Output))
			if err != nil {
				t.Fatal(err)
			}
			hash = len(keys.Left) == 2
		}
		if p.Kind == LogicalFilter && p.Predicate.Op == ">=" {
			residual = true
		}
		for _, child := range p.Children {
			visit(child)
		}
	}
	visit(plan)
	if !hash || !residual || len(plan.Output) != 4 {
		t.Fatalf("hash=%v residual=%v output=%v", hash, residual, plan.Output)
	}
}

func TestExpressionJoinDoesNotHoistVolatileOrMixedKeys(t *testing.T) {
	for _, condition := range []string{"l.id=r.id+random()", "l.id=l.id+r.id"} {
		plan := expressionJoinPlan(t, "SELECT l.id FROM (SELECT 1 id) l JOIN (SELECT 1 id) r ON "+condition)
		var cross bool
		var visit func(*LogicalPlan)
		visit = func(p *LogicalPlan) {
			if p.Kind == LogicalJoin && p.Join == JoinCross {
				cross = true
			}
			for _, c := range p.Children {
				visit(c)
			}
		}
		visit(plan)
		if !cross {
			t.Fatalf("unsafe key was hoisted: %s", condition)
		}
	}
}
