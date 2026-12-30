package session

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/format/scan"
	"github.com/steamwo/fssql/internal/function"
	"github.com/steamwo/fssql/internal/sql/binder"
)

// parquetCountLikeExpr 构造独立的 LIKE 函数表达式，便于覆盖 parquetCountPrefix 分支。
func parquetCountLikeExpr(colType, patType types.LogicalType, colIdx int, pattern string) *binder.BoundExpression {
	return &binder.BoundExpression{
		Kind: binder.BoundFunction, FunctionID: function.LikeID, FunctionKind: function.Scalar,
		Type: types.LogicalType{ID: types.Boolean},
		Children: []*binder.BoundExpression{
			{Kind: binder.BoundColumn, ColumnIndex: colIdx, Type: colType},
			{Kind: binder.BoundLiteral, Literal: pattern, Type: patType},
		},
	}
}

// TestParquetCountPrefix 验证合法 ASCII/中文前缀（含 % 匹配全表的空前缀）下推为 HasPrefix，
// 而非法 UTF-8、替换字符、ESCAPE 多参数、复杂通配及超长模式均回退标量执行。
func TestParquetCountPrefix(t *testing.T) {
	varchar := types.LogicalType{ID: types.Varchar}

	t.Run("合法前缀", func(t *testing.T) {
		for _, tc := range []struct {
			pattern string
			prefix  string
		}{
			{"abc%", "abc"},
			{"abc%%%", "abc"},
			{"%", ""},
			{"中文前缀%", "中文前缀"},
		} {
			got, ok := parquetCountPrefix(parquetCountLikeExpr(varchar, varchar, 2, tc.pattern))
			if !ok || got.Op != scan.HasPrefix || got.ColumnIndex != 2 || got.Value.String != tc.prefix || !got.Value.Type.Same(varchar) {
				t.Fatalf("pattern=%q got=%+v ok=%v", tc.pattern, got, ok)
			}
		}
	})

	t.Run("回退场景", func(t *testing.T) {
		cases := map[string]*binder.BoundExpression{
			"纯下划线":       parquetCountLikeExpr(varchar, varchar, 0, "_%"),
			"前缀内部百分号":    parquetCountLikeExpr(varchar, varchar, 0, "a%b%"),
			"前缀内部下划线":    parquetCountLikeExpr(varchar, varchar, 0, "a_b%"),
			"无百分号后缀":     parquetCountLikeExpr(varchar, varchar, 0, "abc"),
			"非法UTF8":     parquetCountLikeExpr(varchar, varchar, 0, string([]byte{'a', 0xff})+"%"),
			"替换字符":       parquetCountLikeExpr(varchar, varchar, 0, "a"+string(utf8.RuneError)+"%"),
			"超过256字节":    parquetCountLikeExpr(varchar, varchar, 0, strings.Repeat("a", 256)+"%"),
			"非VARCHAR列":  parquetCountLikeExpr(types.LogicalType{ID: types.Integer}, varchar, 0, "abc%"),
			"BLOB列":      parquetCountLikeExpr(types.LogicalType{ID: types.Varchar, Binary: true}, varchar, 0, "abc%"),
			"字面量与列类型不一致": parquetCountLikeExpr(varchar, types.LogicalType{ID: types.Varchar, Binary: true}, 0, "abc%"),
			"负列下标":       parquetCountLikeExpr(varchar, varchar, -1, "abc%"),
		}
		escape3 := parquetCountLikeExpr(varchar, varchar, 0, `a\%%`)
		escape3.Children = append(escape3.Children, &binder.BoundExpression{Kind: binder.BoundLiteral, Literal: `\`, Type: varchar})
		cases["ESCAPE三参数"] = escape3

		for name, expr := range cases {
			if _, ok := parquetCountPrefix(expr); ok {
				t.Fatalf("%s 应回退标量执行，却返回了下推", name)
			}
		}
		if _, ok := parquetCountPrefix(nil); ok {
			t.Fatal("nil 表达式不应通过")
		}
		// 255 字节前缀 + '%' 共 256 字节，属于允许上界。
		if _, ok := parquetCountPrefix(parquetCountLikeExpr(varchar, varchar, 0, strings.Repeat("a", 255)+"%")); !ok {
			t.Fatal("恰好 256 字节的合法前缀模式应允许下推")
		}
	})
}
