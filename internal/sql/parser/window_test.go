package parser

import (
	"testing"

	"github.com/steamwo/fssql/internal/sql/ast"
)

func TestWindowRankAndRowsSyntax(t *testing.T) {
	for _, tc := range []struct{ sql, name, spec string }{
		{`SELECT RANK() OVER (PARTITION BY grp ORDER BY score DESC NULLS FIRST) FROM t`, "__fssql_window_rank", "p=1;o=1;d=1;n=f;f=none"},
		{`SELECT SUM(x) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM t`, "__fssql_window_sum", "p=0;o=1;d=0;n=l;f=rows:2"},
		{`SELECT COUNT(*) OVER (ROWS BETWEEN 0 PRECEDING AND CURRENT ROW) FROM t`, "__fssql_window_count", "p=0;o=0;d=;n=;f=rows:0"},
		{`SELECT SUM(x) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) FROM t`, "__fssql_window_sum", "p=0;o=0;d=;n=;f=prefix1"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			s := mustSelect(t, tc.sql)
			call := s.Projection[0].Expr.(*ast.CallExpr)
			if call.Function.Parts[0].Name != tc.name || call.Args[0].(*ast.LiteralExpr).Value != tc.spec {
				t.Fatalf("unexpected window call: %+v", call)
			}
		})
	}
}

func TestWindowUnsupportedFormsRejected(t *testing.T) {
	for _, sql := range []string{
		`SELECT RANK(1) OVER ()`,
		`SELECT RANK(*) OVER ()`,
		`SELECT RANK() OVER (ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)`,
		`SELECT SUM(DISTINCT x) OVER (ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM t`,
		`SELECT SUM(x) OVER (ROWS BETWEEN -1 PRECEDING AND CURRENT ROW) FROM t`,
		`SELECT SUM(x) OVER (ROWS BETWEEN 1.5 PRECEDING AND CURRENT ROW) FROM t`,
		`SELECT SUM(x) OVER (ROWS BETWEEN 9223372036854775807 PRECEDING AND CURRENT ROW) FROM t`,
		`SELECT SUM(x) OVER (ROWS BETWEEN 18446744073709551616 PRECEDING AND CURRENT ROW) FROM t`,
		`SELECT SUM(x) OVER (ROWS BETWEEN 2 FOLLOWING AND CURRENT ROW) FROM t`,
		`SELECT SUM(x) OVER (ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) FROM t`,
		`SELECT SUM(x) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t`,
		`SELECT SUM(x) OVER (RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) FROM t`,
		`SELECT SUM(x) OVER (GROUPS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM t`,
		`SELECT SUM(x) OVER (ROWS BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) FROM t`,
		`SELECT SUM(x) OVER (ORDER BY id) FROM t`,
	} {
		t.Run(sql, func(t *testing.T) {
			if _, err := Parse(sql); err == nil {
				t.Fatal("unsupported window syntax accepted")
			}
		})
	}
}
