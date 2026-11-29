package expression

import (
	"math"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/sql/binder"
)

func TestSQLModuloBatchRepresentationsAndErrors(t *testing.T) {
	for _, repr := range []string{"flat", "nullable", "dictionary", "constant"} {
		t.Run(repr, func(t *testing.T) {
			manager := memory.NewManager(1 << 20)
			scope := manager.NewScope()
			buffers := memory.NewBufferManager(nil)
			typ := types.LogicalType{ID: types.BigInt}
			base, err := vector.NewFlat(scope, buffers, typ, 4)
			if err != nil {
				t.Fatal(err)
			}
			for row, x := range []int64{17, -17, math.MinInt64, 0} {
				base.SetInt64(row, x)
			}
			left := base
			indices := []uint32{0, 1, 2, 3}
			if repr == "dictionary" {
				indices = []uint32{2, 0, 3, 1}
				left, err = vector.NewDictionary(base, vector.SelectionFrom(indices))
				if err != nil {
					t.Fatal(err)
				}
			} else if repr == "nullable" {
				base.SetNull(1)
			}
			if repr == "constant" {
				base.Release()
				base, err = vector.NewConstant(scope, buffers, typ, 4)
				if err != nil {
					t.Fatal(err)
				}
				base.SetInt64(0, -17)
				left = base
			}
			chunk := &vector.DataChunk{Columns: []*vector.Vector{left}, Cardinality: 4}
			executor := NewExecutor(scope, buffers)
			divisor := &binder.BoundExpression{Kind: binder.BoundLiteral, Type: types.LogicalType{ID: types.Integer}, Literal: "5"}
			expr := &binder.BoundExpression{Kind: binder.BoundBinary, Type: typ, Op: "%", Children: []*binder.BoundExpression{
				{Kind: binder.BoundColumn, Type: typ, ColumnIndex: 0},
				{Kind: binder.BoundCast, Type: typ, Children: []*binder.BoundExpression{divisor}},
			}}
			out, err := executor.ExecuteSQL(expr, chunk)
			if err != nil {
				t.Fatal(err)
			}
			for row := 0; row < 4; row++ {
				x, valid := left.Int64(row)
				got, ok := out.Int64(row)
				if valid != ok || valid && got != x%5 {
					t.Fatalf("row %d: %d/%v; want %d/%v", row, got, ok, x%5, valid)
				}
			}
			out.Release()
			for _, tc := range []struct{ literal, error string }{{"0", "modulo by zero"}, {"-1", "modulo overflow"}} {
				if repr == "constant" && tc.literal == "-1" {
					continue
				}
				divisor.Literal = tc.literal
				out, err := executor.ExecuteSQL(expr, chunk)
				if out != nil {
					out.Release()
				}
				if err == nil || !strings.Contains(err.Error(), tc.error) {
					t.Fatalf("%s: %v", tc.literal, err)
				}
			}
			// Invalid operands must suppress division errors for NULL pairs.
			for row := 0; row < 4; row++ {
				base.SetNull(row)
			}
			divisor.Literal = "0"
			out, err = executor.ExecuteSQL(expr, chunk)
			if err != nil {
				t.Fatal(err)
			}
			for row := 0; row < 4; row++ {
				if out.IsValid(row) {
					t.Fatal("NULL not propagated")
				}
			}
			out.Release()
			chunk.Release()
			if left != base {
				base.Release()
			}
			if scope.Used() != 0 {
				t.Fatalf("managed leak: %d", scope.Used())
			}
		})
	}
}

func TestIntegerWideningPreservesConstants(t *testing.T) {
	for _, target := range []types.LogicalTypeID{types.BigInt, types.Double} {
		for _, null := range []bool{false, true} {
			executor, chunk, cleanup := sqlExecutorFixture(t, vector.DefaultVectorSize)
			child := &binder.BoundExpression{Kind: binder.BoundLiteral, Type: types.LogicalType{ID: types.Integer}, Literal: "1000"}
			if null {
				child.Kind = binder.BoundNull
			}
			out, err := executor.ExecuteSQL(&binder.BoundExpression{Kind: binder.BoundCast, Type: types.LogicalType{ID: target}, Children: []*binder.BoundExpression{child}}, chunk)
			if err != nil {
				t.Fatal(err)
			}
			if out.Kind != vector.Constant || out.Count() != vector.DefaultVectorSize {
				t.Fatalf("constant expanded: %v/%d", out.Kind, out.Count())
			}
			for row := 0; row < chunk.Cardinality; row++ {
				if out.IsValid(row) == null {
					t.Fatal("constant validity changed")
				}
				if !null && target == types.BigInt {
					if v, _ := out.Int64(row); v != 1000 {
						t.Fatal(v)
					}
				}
				if !null && target == types.Double {
					if v, _ := out.Float64(row); v != 1000 {
						t.Fatal(v)
					}
				}
			}
			out.Release()
			cleanup()
		}
	}
}

func TestSQLModuloVaryingNullableDivisors(t *testing.T) {
	manager := memory.NewManager(1 << 20)
	scope := manager.NewScope()
	buffers := memory.NewBufferManager(nil)
	typ := types.LogicalType{ID: types.BigInt}
	left, err := vector.NewFlat(scope, buffers, typ, 4)
	if err != nil {
		t.Fatal(err)
	}
	right, err := vector.NewFlat(scope, buffers, typ, 4)
	if err != nil {
		t.Fatal(err)
	}
	for row, x := range []int64{17, -17, 9, math.MinInt64} {
		left.SetInt64(row, x)
	}
	for row, x := range []int64{5, -5, 0, -1} {
		right.SetInt64(row, x)
	}
	left.SetNull(2)
	right.SetNull(3)
	chunk := &vector.DataChunk{Columns: []*vector.Vector{left, right}, Cardinality: 4}
	executor := NewExecutor(scope, buffers)
	expr := &binder.BoundExpression{Kind: binder.BoundBinary, Type: typ, Op: "%", Children: []*binder.BoundExpression{
		{Kind: binder.BoundColumn, Type: typ, ColumnIndex: 0},
		{Kind: binder.BoundColumn, Type: typ, ColumnIndex: 1},
	}}
	out, err := executor.ExecuteSQL(expr, chunk)
	if err != nil {
		t.Fatal(err)
	}
	for row, want := range []int64{2, -2, 0, 0} {
		got, valid := out.Int64(row)
		if valid != (row < 2) || valid && got != want {
			t.Fatalf("row %d: %d/%v", row, got, valid)
		}
	}
	out.Release()
	left.SetInt64(2, 9)
	out, err = executor.ExecuteSQL(expr, chunk)
	if out != nil {
		out.Release()
	}
	if err == nil || !strings.Contains(err.Error(), "modulo by zero") {
		t.Fatalf("error: %v", err)
	}
	chunk.Release()
	if scope.Used() != 0 {
		t.Fatalf("managed leak: %d", scope.Used())
	}
}
