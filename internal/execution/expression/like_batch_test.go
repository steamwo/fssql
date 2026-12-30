package expression

import (
	"reflect"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/function"
	"github.com/steamwo/fssql/internal/sql/binder"
)

// TestLikeBatchDirectMatchesScalar 验证简单常量模式命中批路径（handled=true），复杂模式回退（handled=false），且结果均与 matchLike 一致。
func TestLikeBatchDirectMatchesScalar(t *testing.T) {
	values := []string{"abc", "abcdef", "zabc", "zabcz", "abczabc", "", "%", "100%", "a_b", "你好世界", "世界你好", "中你好"}
	simple := []string{"abc", "abc%", "%abc", "%abc%", "%", "%%", "", "100%", "%100%", "你%", "%你好%"}
	complexPat := []string{"%a_b%", "a_c%", "ab%d", "%a%d%", "a\uFFFD%", "%\uFFFDx%", "a\xff%"}
	textType := types.LogicalType{ID: types.Varchar}
	expr := &binder.BoundExpression{Kind: binder.BoundFunction, Type: types.LogicalType{ID: types.Boolean}, FunctionID: function.LikeID, FunctionKind: function.Scalar}

	manager := memory.NewManager(8 << 20)
	scope := manager.NewScope()
	buffers := memory.NewBufferManager(nil)
	input, _ := stringBatchInput(t, scope, buffers, values, "flat") // 最后一行被置为 NULL

	run := func(pattern string, wantBatch bool) {
		pat, err := vector.NewConstant(scope, buffers, textType, input.Count())
		if err != nil {
			t.Fatal(err)
		}
		defer pat.Release()
		if err := pat.SetString(0, pattern); err != nil {
			t.Fatal(err)
		}
		args := []*vector.Vector{input, pat}
		batchOut, handled, err := NewExecutor(scope, buffers).executeStringBatch(expr, args, input.Count())
		if err != nil || handled != wantBatch {
			t.Fatalf("pattern=%q handled=%v err=%v wantBatch=%v", pattern, handled, err, wantBatch)
		}
		var out *vector.Vector
		if wantBatch {
			out = batchOut
		} else {
			return
		}
		defer out.Release()
		for row := 0; row < input.Count(); row++ {
			got, valid := out.Bool(row)
			if input.IsValid(row) {
				text, _ := input.String(row)
				want, matchErr := matchLike(text, pattern, -1)
				if matchErr != nil || !valid || got != want {
					t.Fatalf("pattern=%q row=%d text=%q got=(%v,%v) want=%v err=%v", pattern, row, text, got, valid, want, matchErr)
				}
			} else if valid {
				t.Fatalf("NULL text row=%d must stay NULL", row)
			}
		}
	}
	for _, p := range simple {
		run(p, true)
	}
	for _, p := range complexPat {
		run(p, false)
	}
	input.Release()
	if err := scope.Close(); err != nil {
		t.Fatal(err)
	}
	if manager.Used() != 0 {
		t.Fatalf("managed leak=%d", manager.Used())
	}
}

// TestSelectSQLLikeMatchesScalar 验证 SelectSQL 的简单 LIKE 直返与复杂/长模式及自定义覆盖回退均与标量 matchLike/ExecuteSQL 一致；输入含 1 行 NULL，dict 布局会重排行。
func TestSelectSQLLikeMatchesScalar(t *testing.T) {
	longPat := strings.Repeat("abc%", 70)
	patterns := []struct {
		pat    string
		direct bool
	}{{"5feceb%", true}, {"abc%", true}, {"%abc", true}, {"%", true}, {"", true}, {"你%", true}, {"%a_b%", false}, {"a_c%", false}, {longPat, false}, {strings.Repeat("ab", 140), false}}
	for _, layout := range []string{"flat", "dict"} {
		manager := memory.NewManager(8 << 20)
		scope, buffers := manager.NewScope(), memory.NewBufferManager(nil)
		input, children := stringBatchInput(t, scope, buffers, []string{"5feceb66", "5feceb99", "x5feceb", "abc", "a_b", "你好吗", "世界你好", ""}, layout)
		chunk, _ := vector.NewDataChunk(input)
		e := NewExecutor(scope, buffers)
		for _, tc := range patterns {
			pat := tc.pat
			expr := &binder.BoundExpression{Kind: binder.BoundFunction, Type: types.LogicalType{ID: types.Boolean}, FunctionID: function.LikeID, FunctionKind: function.Scalar,
				Children: []*binder.BoundExpression{{Kind: binder.BoundColumn, Type: input.Type, ColumnIndex: 0}, {Kind: binder.BoundLiteral, Type: input.Type, Literal: pat}}}
			got, handled, err := e.SelectSQL(expr, chunk, nil)
			if err != nil || handled != tc.direct {
				t.Fatalf("layout=%s pat=%q handled=%v want=%v err=%v", layout, pat, handled, tc.direct, err)
			}
			out, err := e.ExecuteSQL(expr, chunk)
			if err != nil {
				t.Fatal(err)
			}
			var want, evalRows []int
			for row := 0; row < input.Count(); row++ {
				text, valid := input.String(row)
				if valid {
					ok, _ := matchLike(text, pat, -1)
					if ok {
						want = append(want, row)
					}
				}
				b, bv := out.Bool(row)
				if !input.IsValid(row) && bv {
					t.Fatalf("NULL row %d 不应返回非 NULL", row)
				}
				if bv && b {
					evalRows = append(evalRows, row)
				}
			}
			out.Release()
			if (handled && !reflect.DeepEqual(got, want)) || !reflect.DeepEqual(evalRows, want) {
				t.Fatalf("layout=%s pat=%q got=%v eval=%v want=%v", layout, pat, got, evalRows, want)
			}
		}
		// 自定义覆盖回退：覆盖 LIKE 后 SelectSQL 必须返回 handled=false，且标量走自定义 Eval。
		calls := 0
		e.Scalars = ScalarRegistry{function.LikeID: {NullHandling: ScalarNullPropagate, Eval: func([]ScalarValue) (ScalarValue, error) {
			calls++
			return ScalarValue{Type: types.LogicalType{ID: types.Boolean}, Valid: true, Bool: true}, nil
		}}}
		expr := &binder.BoundExpression{Kind: binder.BoundFunction, Type: types.LogicalType{ID: types.Boolean}, FunctionID: function.LikeID, FunctionKind: function.Scalar,
			Children: []*binder.BoundExpression{{Kind: binder.BoundColumn, Type: input.Type, ColumnIndex: 0}, {Kind: binder.BoundLiteral, Type: input.Type, Literal: "abc%"}}}
		if _, handled, err := e.SelectSQL(expr, chunk, nil); err != nil || handled {
			t.Fatalf("覆盖后 handled=%v err=%v", handled, err)
		}
		out, err := e.ExecuteSQL(expr, chunk)
		if err != nil {
			t.Fatal(err)
		}
		out.Release()
		if calls != input.Count()-1 { // 最后一行为 NULL，NullPropagate 不调用 Eval
			t.Fatalf("覆盖 Eval 调用=%d want=%d", calls, input.Count()-1)
		}
		chunk.Release()
		for _, child := range children {
			child.Release()
		}
		if err := scope.Close(); err != nil || manager.Used() != 0 {
			t.Fatalf("受管泄漏 scopeClose=%v used=%d", err, manager.Used())
		}
	}
}
