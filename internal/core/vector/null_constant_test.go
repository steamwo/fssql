package vector

import (
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
)

func TestPayloadFreeNullConstantsReadCopyAndRelease(t *testing.T) {
	for _, typ := range []types.LogicalType{{ID: types.Boolean}, {ID: types.Integer}, {ID: types.BigInt}, {ID: types.Double}, {ID: types.Varchar}, types.NewList(types.LogicalType{ID: types.BigInt}), types.NewStruct(types.StructField{Name: "n", Type: types.LogicalType{ID: types.BigInt}})} {
		constant, err := NewNullConstant(typ, 2048)
		if err != nil {
			t.Fatal(err)
		}
		if constant.data != nil || constant.heap != nil {
			t.Fatal("NULL allocated payload")
		}
		for row := 0; row < constant.Count(); row++ {
			if constant.IsValid(row) {
				t.Fatal("NULL became valid")
			}
			constant.SetNull(row)
		}
		manager := memory.NewManager(1 << 20)
		scope := manager.NewScope()
		buffers := memory.NewBufferManager(nil)
		copy, err := CopySelection(scope, buffers, constant, []int{2047, 0, 20})
		if err != nil {
			t.Fatal(err)
		}
		constant.Release()
		for row := 0; row < copy.Count(); row++ {
			if copy.IsValid(row) {
				t.Fatal("copied NULL became valid")
			}
		}
		copy.Release()
		if manager.Used() != 0 {
			t.Fatal("managed leak")
		}
	}
	if _, err := NewNullConstant(types.LogicalType{ID: types.BigInt}, -1); err == nil {
		t.Fatal("negative cardinality accepted")
	}
}
