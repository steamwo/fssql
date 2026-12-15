package vector

import (
	"errors"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
)

// TestGrowFlatPreservesValues 验证跨有效位图边界扩容时保留数值、NULL 以及外部字符串引用
func TestGrowFlatPreservesValues(t *testing.T) {
	for _, typ := range []types.LogicalType{{ID: types.BigInt}, {ID: types.Boolean}, {ID: types.Varchar}} {
		for _, initial := range []int{0, 3, 63, 65} {
			scope := memory.NewManager(1 << 20).NewScope()
			value, err := NewFlat(scope, memory.NewBufferManager(nil), typ, initial)
			if err != nil {
				t.Fatal(err)
			}
			text := strings.Repeat("长\x00value", 20)
			for row := 0; row < initial; row++ {
				switch typ.ID {
				case types.BigInt:
					value.SetInt64(row, int64(row+10))
				case types.Boolean:
					value.SetBool(row, row%2 == 0)
				case types.Varchar:
					if err := value.SetString(row, text); err != nil {
						t.Fatal(err)
					}
				}
				if row%7 == 0 {
					value.SetNull(row)
				}
			}
			if err := value.GrowFlat(140); err != nil || value.Count() != 140 {
				t.Fatalf("grow=%v count=%d", err, value.Count())
			}
			for row := 0; row < 140; row++ {
				if row < initial && row%7 == 0 {
					if value.IsValid(row) {
						t.Fatalf("NULL at %d became valid", row)
					}
					continue
				}
				if !value.IsValid(row) {
					t.Fatalf("valid row %d became NULL", row)
				}
				if row >= initial {
					continue
				}
				switch typ.ID {
				case types.BigInt:
					if got, _ := value.Int64(row); got != int64(row+10) {
						t.Fatalf("row=%d value=%d", row, got)
					}
				case types.Boolean:
					if got, _ := value.Bool(row); got != (row%2 == 0) {
						t.Fatalf("row=%d value=%v", row, got)
					}
				case types.Varchar:
					if got, _ := value.String(row); got != text {
						t.Fatalf("row=%d string was changed", row)
					}
				}
			}
			value.Release()
			if scope.Used() != 0 {
				t.Fatalf("growth leaked %d bytes", scope.Used())
			}
		}
	}
}

// TestGrowFlatFailureKeepsVector 验证预算或分配失败不会改变原向量及有效位图
func TestGrowFlatFailureKeepsVector(t *testing.T) {
	for _, budget := range []int64{32, 1024} {
		scope := memory.NewManager(budget).NewScope()
		injected := errors.New("grow allocator failed")
		allocator := memory.NewBufferManager(func(size int) ([]byte, error) {
			if size > 24 {
				return nil, injected
			}
			return make([]byte, size), nil
		})
		value, err := NewFlat(scope, allocator, types.LogicalType{ID: types.BigInt}, 3)
		if err != nil {
			t.Fatal(err)
		}
		value.SetInt64(1, 42)
		value.SetNull(0)
		err = value.GrowFlat(70)
		want := injected
		if budget == 32 {
			want = memory.ErrLimitExceeded
		}
		got, valid := value.Int64(1)
		if !errors.Is(err, want) || value.Count() != 3 || scope.Used() != 24 || !valid || got != 42 || value.IsValid(0) {
			t.Fatalf("grow=%v count=%d used=%d value=%d valid=%v", err, value.Count(), scope.Used(), got, valid)
		}
		value.Release()
		if scope.Used() != 0 {
			t.Fatal("failed growth leaked memory")
		}
	}
}
