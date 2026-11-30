package expression

import (
	"errors"
	"math"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/function"
	"github.com/steamwo/fssql/internal/sql/binder"
)

func TestWindowRankOwnsPeerAcrossChunks(t *testing.T) {
	_, executor, scope, buffers := windowTestEnvironment(t)
	textType := types.LogicalType{ID: types.Varchar}
	expr := windowRowNumberExpr(windowColumn(0, textType))
	expr.FunctionID = function.WindowRankID
	expr.Children[0].Literal = "p=1;o=1;d=0;n=l;f=none"
	expr.Children = append(expr.Children, windowColumn(1, textType))
	const partition = "partition-alpha-0123456789"
	const peer = "peer-alpha-0123456789"
	groups, peers := make([]string, 2048), make([]string, 2048)
	for i := range groups {
		groups[i], peers[i] = partition, peer
	}
	first, err := vector.NewDataChunk(windowStringVector(t, scope, buffers, groups), windowStringVector(t, scope, buffers, peers))
	if err != nil {
		t.Fatal(err)
	}
	want := make([]int64, 2048)
	for i := range want {
		want[i] = 1
	}
	assertWindowRowNumbers(t, executor, expr, first, want)
	first.Release()
	second, err := vector.NewDataChunk(
		windowStringVector(t, scope, buffers, []string{partition, partition, partition, partition, "new-partition-0123456789"}),
		windowStringVector(t, scope, buffers, []string{peer, "peer-beta-0123456789", "", "", ""}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Release()
	for i := 2; i < 5; i++ {
		second.Columns[1].SetNull(i)
	}
	assertWindowRowNumbers(t, executor, expr, second, []int64{1, 2050, 2051, 2051, 1})
	for _, x := range windowStateFor(executor, expr).keyScratch {
		if x.Bytes != nil {
			t.Fatal("rank retained borrowed key bytes")
		}
	}
}

func boundedFloatExpr() *binder.BoundExpression {
	typ := types.LogicalType{ID: types.Double}
	return &binder.BoundExpression{Kind: binder.BoundFunction, FunctionID: function.WindowSumID, FunctionKind: function.Scalar, Type: typ,
		Children: []*binder.BoundExpression{
			{Kind: binder.BoundLiteral, Type: types.LogicalType{ID: types.Varchar}, Literal: "p=1;o=0;d=;n=;f=rows:128"},
			windowColumn(0, typ), windowColumn(1, types.LogicalType{ID: types.BigInt}),
		}}
}

func TestWindowRowsFloatingGrowthAndExpiry(t *testing.T) {
	_, executor, scope, buffers := windowTestEnvironment(t)
	expr := boundedFloatExpr()
	value := func(i int) (float64, bool) {
		switch i {
		case 0:
			return math.NaN(), true
		case 100:
			return math.Inf(1), true
		case 101:
			return math.Inf(-1), true
		case 399:
			return 1e300, true
		}
		return float64(i%17) / 4, i%13 != 0
	}
	for start := 0; start < 600; start += 137 {
		count := min(137, 600-start)
		input, err := vector.NewFlat(scope, buffers, types.LogicalType{ID: types.Double}, count)
		if err != nil {
			t.Fatal(err)
		}
		group, err := vector.NewFlat(scope, buffers, types.LogicalType{ID: types.BigInt}, count)
		if err != nil {
			input.Release()
			t.Fatal(err)
		}
		for row := 0; row < count; row++ {
			i := start + row
			x, valid := value(i)
			if valid {
				input.SetFloat64(row, x)
			} else {
				input.SetNull(row)
			}
			group.SetInt64(row, int64(i/300))
		}
		chunk, err := vector.NewDataChunk(input, group)
		if err != nil {
			t.Fatal(err)
		}
		out, err := executor.ExecuteSQL(expr, chunk)
		chunk.Release()
		if err != nil {
			t.Fatal(err)
		}
		for row := 0; row < count; row++ {
			i := start + row
			var want float64
			valid := false
			for j := max(i/300*300, i-128); j <= i; j++ {
				if x, ok := value(j); ok {
					valid = true
					want += x
				}
			}
			got, ok := out.Float64(row)
			if ok != valid || !(got == want || math.IsNaN(got) && math.IsNaN(want)) {
				out.Release()
				t.Fatalf("row=%d sum=%v valid=%v want=%v valid=%v", i, got, ok, want, valid)
			}
		}
		out.Release()
	}
}

func TestWindowRowsBufferLimitCleanup(t *testing.T) {
	manager, executor, scope, buffers := windowTestEnvironment(t)
	input, err := vector.NewFlat(scope, buffers, types.LogicalType{ID: types.Double}, 1)
	if err != nil {
		t.Fatal(err)
	}
	input.SetFloat64(0, 1)
	group, err := vector.NewFlat(scope, buffers, types.LogicalType{ID: types.BigInt}, 1)
	if err != nil {
		t.Fatal(err)
	}
	group.SetInt64(0, 0)
	chunk, err := vector.NewDataChunk(input, group)
	if err != nil {
		t.Fatal(err)
	}
	// Leave room for the result vector but deny the first history allocation.
	reservation, err := scope.Reserve(memory.TagMetadata, manager.Limit()-manager.Used()-8)
	if err != nil {
		t.Fatal(err)
	}
	out, err := executor.ExecuteSQL(boundedFloatExpr(), chunk)
	if out != nil {
		out.Release()
	}
	reservation.Release()
	chunk.Release()
	ReleaseWindowState(executor)
	if !errors.Is(err, memory.ErrLimitExceeded) {
		t.Fatalf("expected frame memory limit error, got %v", err)
	}
	if manager.Used() != 0 {
		t.Fatalf("failed window leaked %d bytes", manager.Used())
	}
}
