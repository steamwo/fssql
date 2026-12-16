package expression

import (
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/function"
	"github.com/steamwo/fssql/internal/sql/binder"
)

func substrBatchExpression(withLength bool) *binder.BoundExpression {
	text := types.LogicalType{ID: types.Varchar}
	integer := types.LogicalType{ID: types.BigInt}
	expr := &binder.BoundExpression{Kind: binder.BoundFunction, Type: text, FunctionID: function.SubstrID, FunctionKind: function.Scalar,
		Children: []*binder.BoundExpression{{Kind: binder.BoundColumn, Type: text, ColumnIndex: 0}, {Kind: binder.BoundColumn, Type: integer, ColumnIndex: 1}}}
	if withLength {
		expr.Children = append(expr.Children, &binder.BoundExpression{Kind: binder.BoundColumn, Type: integer, ColumnIndex: 2})
	}
	return expr
}

func TestSubstrBatchRepresentationsAndOwnership(t *testing.T) {
	for _, layout := range []string{"flat", "constant", "nested_dictionary"} {
		for _, withLength := range []bool{false, true} {
			name := layout + "/suffix"
			if withLength {
				name = layout + "/length"
			}
			t.Run(name, func(t *testing.T) {
				manager := memory.NewManager(1 << 20)
				scope := manager.NewScope()
				buffers := memory.NewBufferManager(nil)
				values := []string{"你好世界😊-a string longer than inline storage", "13812345678", "", "abc", "a\xffβ\xfe😊", "a\uFFFDx", "NULL"}
				input, children := stringBatchInput(t, scope, buffers, values, layout)
				integer := types.LogicalType{ID: types.BigInt}
				start, err := vector.NewFlat(scope, buffers, integer, len(values))
				if err != nil {
					t.Fatal(err)
				}
				length, err := vector.NewFlat(scope, buffers, integer, len(values))
				if err != nil {
					t.Fatal(err)
				}
				starts := []int64{1, -4, 0, -20, 2, math.MaxInt64, math.MinInt64}
				lengths := []int64{30, 3, 2, 22, 3, math.MaxInt64, -1}
				for row := range values {
					start.SetInt64(row, starts[row])
					length.SetInt64(row, lengths[row])
				}
				start.SetNull(1)
				length.SetNull(3)
				if layout == "constant" {
					constant, err := vector.NewConstant(scope, buffers, integer, len(values))
					if err != nil {
						t.Fatal(err)
					}
					constant.SetInt64(0, -24)
					start.Release()
					start = constant
				} else if layout == "nested_dictionary" {
					selection := vector.SelectionFrom([]uint32{4, 3, 1, 6, 2, 0, 5})
					for _, target := range []**vector.Vector{&start, &length} {
						base := *target
						inner, err := vector.NewDictionary(base, selection)
						if err != nil {
							t.Fatal(err)
						}
						outer, err := vector.NewDictionary(inner, selection)
						if err != nil {
							t.Fatal(err)
						}
						*target = outer
						children = append(children, inner, base)
					}
				}
				chunk, err := vector.NewDataChunk(input, start, length)
				if err != nil {
					t.Fatal(err)
				}
				expr := substrBatchExpression(withLength)
				want := make([]ScalarValue, len(values))
				for row := range want {
					args := make([]ScalarValue, len(expr.Children))
					for column := range args {
						args[column], err = scalarFromVector(chunk.Columns[column], row)
						if err != nil {
							t.Fatal(err)
						}
					}
					want[row], err = evalBuiltinScalar(function.SubstrID, expr.Type, args)
					if err != nil {
						t.Fatal(err)
					}
				}
				out, err := NewExecutor(scope, buffers).ExecuteSQL(expr, chunk)
				if err != nil {
					t.Fatal(err)
				}
				chunk.Release()
				for _, child := range children {
					child.Release()
				}
				for row, expected := range want {
					got, valid := out.Bytes(row)
					if valid != expected.Valid || valid && string(got) != string(expected.Bytes) {
						t.Fatalf("row=%d got=%q valid=%v want=%q valid=%v", row, got, valid, expected.Bytes, expected.Valid)
					}
				}
				out.Release()
				if scope.Used() != 0 {
					t.Fatalf("managed leak=%d", scope.Used())
				}
			})
		}
	}
}

func TestSubstrBatchBoundaries(t *testing.T) {
	for _, text := range []string{"", "abc", "你好世界😊", "a\xffβ\xfe😊"} {
		for _, start := range []int64{math.MinInt64, -20, -6, -4, -1, 0, 1, 2, 5, 20, math.MaxInt64} {
			for _, n := range []int64{-2, 0, 1, 2, 5, 20, math.MaxInt64} {
				for _, length := range []*int64{nil, &n} {
					got := substrBytes([]byte(text), start, length)
					if want := substrRunes(text, start, length); string(got) != want {
						t.Fatalf("text=%q start=%d length=%v got=%q want=%q", text, start, length, got, want)
					}
				}
			}
		}
	}
}

func TestSubstrBatchReleasesOutputOnLimit(t *testing.T) {
	const rows = 8
	manager := memory.NewManager(1 << 20)
	scope := manager.NewScope()
	buffers := memory.NewBufferManager(nil)
	input, children := stringBatchInput(t, scope, buffers, []string{strings.Repeat("你", 20), strings.Repeat("a", 60), strings.Repeat("b", 60), strings.Repeat("c", 60), strings.Repeat("d", 60), strings.Repeat("e", 60), strings.Repeat("f", 60), "NULL"}, "flat")
	start, err := vector.NewConstant(scope, buffers, types.LogicalType{ID: types.BigInt}, rows)
	if err != nil {
		t.Fatal(err)
	}
	start.SetInt64(0, 1)
	chunk, err := vector.NewDataChunk(input, start)
	if err != nil {
		t.Fatal(err)
	}
	inputUsed := manager.Used()
	// Allow the output vector and initial string heap, but reject heap growth.
	reservation, err := scope.Reserve(memory.TagMetadata, (1<<20)-inputUsed-rows*24-64)
	if err != nil {
		t.Fatal(err)
	}
	out, err := NewExecutor(scope, buffers).ExecuteSQL(substrBatchExpression(false), chunk)
	if out != nil {
		out.Release()
		t.Fatal("limit error returned an output vector")
	}
	if !errors.Is(err, memory.ErrLimitExceeded) {
		t.Fatalf("error=%v want=%v", err, memory.ErrLimitExceeded)
	}
	reservation.Release()
	if got := manager.Used(); got != inputUsed {
		t.Fatalf("output retained managed bytes: %d want %d", got, inputUsed)
	}
	chunk.Release()
	for _, child := range children {
		child.Release()
	}
	if scope.Used() != 0 {
		t.Fatalf("managed leak=%d", scope.Used())
	}
}

func BenchmarkSubstrBatch2048(b *testing.B) {
	for _, value := range []string{"13812345678", "你好世界😊-a string longer than inline storage"} {
		b.Run(value, func(b *testing.B) {
			manager := memory.NewManager(8 << 20)
			scope := manager.NewScope()
			buffers := memory.NewBufferManager(nil)
			input, err := vector.NewFlat(scope, buffers, types.LogicalType{ID: types.Varchar}, 2048)
			if err != nil {
				b.Fatal(err)
			}
			for row := 0; row < 2048; row++ {
				if err := input.SetString(row, value); err != nil {
					b.Fatal(err)
				}
			}
			start, err := vector.NewConstant(scope, buffers, types.LogicalType{ID: types.BigInt}, 2048)
			if err != nil {
				b.Fatal(err)
			}
			start.SetInt64(0, 2)
			length, err := vector.NewConstant(scope, buffers, start.Type, 2048)
			if err != nil {
				b.Fatal(err)
			}
			length.SetInt64(0, 16)
			chunk, err := vector.NewDataChunk(input, start, length)
			if err != nil {
				b.Fatal(err)
			}
			executor := NewExecutor(scope, buffers)
			expr := substrBatchExpression(true)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err := executor.ExecuteSQL(expr, chunk)
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
			b.StopTimer()
			chunk.Release()
			if scope.Used() != 0 {
				b.Fatalf("managed leak=%d", scope.Used())
			}
		})
	}
}
