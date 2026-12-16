package export

import (
	"bytes"
	"errors"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
)

func TestParquetBooleanPlainRepresentations(t *testing.T) {
	for _, layout := range []string{"flat", "constant", "nested_dictionary"} {
		for _, nulls := range []string{"none", "mixed", "all"} {
			t.Run(layout+"/"+nulls, func(t *testing.T) {
				const rows, limit = 137, 1 << 20
				scope := memory.NewManager(limit).NewScope()
				bm := memory.NewBufferManager(nil)
				typ := types.LogicalType{ID: types.Boolean}
				base := newVector(t, scope, bm, typ, rows)
				for row := 0; row < rows; row++ {
					base.SetBool(row, row%3 == 0)
					if nulls == "all" || nulls == "mixed" && row%5 == 0 {
						base.SetNull(row)
					}
				}
				input := base
				if layout == "constant" {
					var err error
					input, err = vector.NewConstant(scope, bm, typ, rows)
					if err != nil {
						t.Fatal(err)
					}
					if err := vector.CopyValue(base, 0, input, 0); err != nil {
						t.Fatal(err)
					}
				} else if layout == "nested_dictionary" {
					selection := make([]uint32, rows)
					for row := range selection {
						selection[row] = uint32(rows - 1 - row)
					}
					inner, err := vector.NewOwnedDictionary(scope, base, vector.SelectionFrom(selection))
					if err != nil {
						t.Fatal(err)
					}
					for row := range selection {
						selection[row] = uint32((row + 3) % rows)
					}
					input, err = vector.NewOwnedDictionary(scope, inner, vector.SelectionFrom(selection))
					if err != nil {
						t.Fatal(err)
					}
				}
				for _, span := range [][2]int{{0, 0}, {0, rows}, {1, 63}, {65, 64}, {136, 1}, {rows, 0}} {
					page, err := newParquetPageBuffer(scope, bm, 8)
					if err != nil {
						t.Fatal(err)
					}
					prefix := []byte{0x12, 0x34, 0x56}
					if err := page.Append(prefix); err != nil {
						t.Fatal(err)
					}
					want := append([]byte(nil), prefix...)
					bits := 0
					for row := span[0]; row < span[0]+span[1]; row++ {
						value, valid := input.Bool(row)
						if !valid {
							continue
						}
						if bits%8 == 0 {
							want = append(want, 0)
						}
						if value {
							want[len(want)-1] |= 1 << uint(bits%8)
						}
						bits++
					}
					hold, err := scope.Reserve(memory.TagMetadata, limit-scope.Used())
					if err != nil {
						t.Fatal(err)
					}
					err = encodeParquetPlain(page, input, typ, span[0], span[1])
					if len(want) > 8 {
						if !errors.Is(err, memory.ErrLimitExceeded) {
							t.Fatalf("expected limit error, got %v", err)
						}
					} else if err != nil {
						t.Fatal(err)
					}
					hold.Release()
					page.used = len(prefix)
					if err := encodeParquetPlain(page, input, typ, span[0], span[1]); err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(page.Bytes(), want) {
						t.Fatalf("span=%v got=%x want=%x", span, page.Bytes(), want)
					}
					page.Release()
				}
				input.Release()
				if layout == "constant" {
					base.Release()
				}
				if scope.Used() != 0 {
					t.Fatalf("managed leak=%d", scope.Used())
				}
			})
		}
	}
}
