package vector

import (
	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"testing"
)

func TestDictionaryBatchStringOwnershipAndReuse(t *testing.T) {
	mm := memory.NewManager(1 << 20)
	scope := mm.NewScope()
	bm := memory.NewBufferManager(nil)
	typ := types.LogicalType{ID: types.Varchar}
	dict, err := NewFlat(scope, bm, typ, 3)
	if err != nil {
		t.Fatal(err)
	}
	const external = "long heap-backed text\x00with a NUL"
	if err := dict.SetString(0, external); err != nil {
		t.Fatal(err)
	}
	if err := dict.SetString(1, "abcdef"); err != nil {
		t.Fatal(err)
	}
	dict.SetNull(2)
	out, err := NewFlat(scope, bm, typ, 4)
	if err != nil {
		t.Fatal(err)
	}
	out.SetNull(1)
	if err := CopyDictionaryIndices(out, 1, dict, []uint32{0, 2, 1}); err != nil {
		t.Fatal(err)
	}
	if err := CopyDictionaryIndicesSelected(out, dict, []uint32{0, 1}, []int{0, 1}); err != nil {
		t.Fatal(err)
	}
	if err := CopyDictionaryIndices(out, 0, dict, []uint32{3}); err == nil {
		t.Fatal("accepted invalid index")
	}
	if err := CopyDictionaryIndicesSelected(out, dict, []uint32{0}, []int{-1}); err == nil {
		t.Fatal("accepted invalid position")
	}
	dict.Release()
	for row, want := range []string{external, "abcdef", "", "abcdef"} {
		got, ok := out.String(row)
		if ok != (row != 2) || ok && got != want {
			t.Fatalf("row=%d got=%q valid=%v", row, got, ok)
		}
	}
	// A source can be borrowed from the same inline slot during reuse.
	view, _ := out.BorrowBytes()
	a, _ := view.Value(1)
	b, _ := view.Value(3)
	w, err := out.NewStringBatchWriter()
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(1, a[1:3]); err != nil {
		t.Fatal(err)
	}
	if err := w.AppendParts(3, b[3:], b[:3]); err != nil {
		t.Fatal(err)
	}
	w.Commit()
	if got, _ := out.String(1); got != "bc" {
		t.Fatal(got)
	}
	if got, _ := out.String(3); got != "defabc" {
		t.Fatal(got)
	}
	out.Release()
	if mm.Used() != 0 {
		t.Fatalf("leak=%d", mm.Used())
	}
}

func TestDictionaryBatch64ValidAndNullable(t *testing.T) {
	mm := memory.NewManager(1 << 20)
	scope := mm.NewScope()
	bm := memory.NewBufferManager(nil)
	typ := types.LogicalType{ID: types.BigInt}
	dict, err := NewFlat(scope, bm, typ, 2)
	if err != nil {
		t.Fatal(err)
	}
	out, err := NewFlat(scope, bm, typ, 4)
	if err != nil {
		t.Fatal(err)
	}
	dict.SetInt64(0, -99)
	dict.SetInt64(1, 1<<53+1)
	indices := []uint32{1, 0, 1}
	if err := CopyDictionaryIndices(out, 1, dict, indices); err != nil {
		t.Fatal(err)
	}
	if got, ok := out.Int64(1); !ok || got != 1<<53+1 {
		t.Fatalf("got %d %v", got, ok)
	}
	if err := CopyDictionaryIndices(out, 0, dict, []uint32{2}); err == nil {
		t.Fatal("accepted invalid index")
	}
	out.SetNull(1)
	dict.SetNull(0)
	if err := CopyDictionaryIndices(out, 1, dict, indices); err != nil {
		t.Fatal(err)
	}
	if got, ok := out.Int64(1); !ok || got != 1<<53+1 || out.IsValid(2) {
		t.Fatal("validity not refreshed")
	}
	out.Release()
	dict.Release()
	if mm.Used() != 0 {
		t.Fatalf("leak=%d", mm.Used())
	}
}
