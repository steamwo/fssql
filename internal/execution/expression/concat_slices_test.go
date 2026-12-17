package expression

import (
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/function"
	"github.com/steamwo/fssql/internal/sql/binder"
)

func slicedConcatExpr() *binder.BoundExpression {
	text := types.LogicalType{ID: types.Varchar}
	bigint := types.LogicalType{ID: types.BigInt}
	slice := func(pos string) *binder.BoundExpression {
		return &binder.BoundExpression{Kind: binder.BoundFunction, FunctionKind: function.Scalar, FunctionID: function.SubstrID, Type: text,
			Children: []*binder.BoundExpression{
				{Kind: binder.BoundColumn, ColumnIndex: 0, Type: text},
				{Kind: binder.BoundCast, Type: bigint, Children: []*binder.BoundExpression{{Kind: binder.BoundLiteral, Type: types.LogicalType{ID: types.Integer}, Literal: pos}}},
				{Kind: binder.BoundLiteral, Type: bigint, Literal: "3"},
			}}
	}
	concat := func(a, b *binder.BoundExpression) *binder.BoundExpression {
		return &binder.BoundExpression{Kind: binder.BoundFunction, FunctionKind: function.Scalar, FunctionID: function.ConcatID, Type: text, Children: []*binder.BoundExpression{a, b}}
	}
	return concat(concat(slice("1"), &binder.BoundExpression{Kind: binder.BoundLiteral, Type: text, Literal: "---"}), slice("6"))
}

func TestConcatSlicesOwnsUnicodeAndNulls(t *testing.T) {
	for _, layout := range []string{"flat", "constant", "nested_dictionary"} {
		mm := memory.NewManager(1 << 20)
		scope := mm.NewScope()
		bm := memory.NewBufferManager(nil)
		e := NewExecutor(scope, bm)
		input, children := stringBatchInput(t, scope, bm, []string{"🙂中文bcdefgh", "a\xffbcd\xfegh", "12345678", "", "NULL"}, layout)
		chunk := &vector.DataChunk{Columns: []*vector.Vector{input}, Cardinality: input.Count()}
		want := make([]string, input.Count())
		valid := make([]bool, input.Count())
		for row := range input.Count() {
			text, ok := input.String(row)
			valid[row] = ok
			n := int64(3)
			want[row] = substrRunes(text, 1, &n) + "---" + substrRunes(text, 6, &n)
		}
		out, handled, err := e.executeConcatSlices(slicedConcatExpr(), chunk)
		if !handled || err != nil {
			t.Fatalf("%s handled=%v err=%v", layout, handled, err)
		}
		chunk.Release()
		for _, v := range children {
			v.Release()
		}
		for row := range want {
			got, ok := out.String(row)
			if ok != valid[row] || ok && got != want[row] {
				t.Fatalf("%s row=%d got %q valid=%v want %q valid=%v", layout, row, got, ok, want[row], valid[row])
			}
		}
		out.Release()
		if mm.Used() != 0 {
			t.Fatalf("leak=%d", mm.Used())
		}
	}
}

func TestConcatSlicesLeavesOverridesAndUnsupportedExpressionsAlone(t *testing.T) {
	mm := memory.NewManager(1 << 20)
	scope := mm.NewScope()
	bm := memory.NewBufferManager(nil)
	e := NewExecutor(scope, bm)
	input, _ := stringBatchInput(t, scope, bm, []string{"first long string", "second", "NULL"}, "flat")
	chunk := &vector.DataChunk{Columns: []*vector.Vector{input}, Cardinality: input.Count()}
	defer chunk.Release()
	fallback := func(expr *binder.BoundExpression) {
		t.Helper()
		if out, handled, err := e.executeConcatSlices(expr, chunk); handled || out != nil || err != nil {
			t.Fatalf("expected scalar fallback: %v %v", handled, err)
		}
	}
	for _, id := range []function.ID{function.SubstrID, function.ConcatID} {
		e.Scalars = ScalarRegistry{id: ScalarRuntime{}}
		fallback(slicedConcatExpr())
	}
	e.Scalars = nil
	expr := slicedConcatExpr()
	expr.Children[0].Children[1].Literal = strings.Repeat("x", concatSliceBytes)
	fallback(expr)
	expr = slicedConcatExpr()
	expr.Children[1].Children[0].ColumnIndex = 1
	fallback(expr)
	expr = slicedConcatExpr()
	expr.Children[1].Children[1].Children[0].Literal = "2147483648"
	fallback(expr)
	for _, bad := range []string{"0", "-2", "9223372036854775807"} {
		expr = slicedConcatExpr()
		expr.Children[1].Children[2].Literal = bad
		fallback(expr)
	}
}

func TestShortSliceASCIIRejectsEveryHighBit(t *testing.T) {
	for n := 0; n <= 65; n++ {
		b := []byte(strings.Repeat("a", n))
		if shortSliceASCII(b) != (n <= 64) {
			t.Fatalf("prefix=%d", n)
		}
		for i := range b {
			b[i] = 0x80
			if shortSliceASCII(b) {
				t.Fatalf("length=%d high bit at %d", n, i)
			}
			b[i] = 'a'
		}
	}
}
