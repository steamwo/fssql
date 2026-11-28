package vector

import (
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
)

func TestReferencePreservesSelectionValidityAndOwnership(t *testing.T) {
	manager := memory.NewManager(1 << 20)
	scope := manager.NewScope()
	buffers := memory.NewBufferManager(nil)
	base, err := NewFlat(scope, buffers, types.LogicalType{ID: types.BigInt}, 4)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		base.SetInt64(i, int64(i+10))
	}
	base.SetNull(1)
	ref, err := NewReference(base, 3)
	if err != nil {
		t.Fatal(err)
	}
	view, _ := ref.BorrowFixedWidth()
	if _, _, flat := view.FlatData(); !flat {
		t.Fatal("identity reference hid flat storage")
	}
	selected, err := NewDictionary(ref, SelectionFrom([]uint32{2, 1, 0}))
	if err != nil {
		t.Fatal(err)
	}
	nested, err := NewReference(selected, 3)
	if err != nil {
		t.Fatal(err)
	}
	view, _ = nested.BorrowFixedWidth()
	if _, _, flat := view.FlatData(); flat {
		t.Fatal("selected input exposed as flat")
	}
	for row, want := range []int64{12, 0, 10} {
		got, valid := nested.Int64(row)
		if row == 1 {
			if valid {
				t.Fatal("NULL lost")
			}
		} else if !valid || got != want {
			t.Fatalf("row %d: %d/%v", row, got, valid)
		}
	}
	nested.Release()
	selected.Release()
	ref.Release()
	if got, valid := base.Int64(2); !valid || got != 12 {
		t.Fatal("reference released its input")
	}
	if ref, err := NewReference(base, 5); err == nil || ref != nil {
		t.Fatal("invalid prefix accepted")
	}
	if allocations := testing.AllocsPerRun(100, func() {
		ref, err := NewReference(base, 4)
		if err != nil {
			panic(err)
		}
		ref.Release()
	}); allocations > 1 {
		t.Fatalf("identity indices allocated: %g allocations", allocations)
	}
	base.Release()
	constant, err := NewConstant(scope, buffers, types.LogicalType{ID: types.BigInt}, 4)
	if err != nil {
		t.Fatal(err)
	}
	constant.SetInt64(0, 42)
	ref, err = NewReference(constant, 4)
	if err != nil {
		t.Fatal(err)
	}
	if !ref.IsConstant() {
		t.Fatal("constant encoding hidden by reference")
	}
	if got, valid := ref.Int64(3); !valid || got != 42 {
		t.Fatal("constant reference changed")
	}
	ref.Release()
	constant.Release()
	if scope.Used() != 0 {
		t.Fatalf("managed leak: %d", scope.Used())
	}
}
