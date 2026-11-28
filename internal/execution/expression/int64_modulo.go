package expression

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/steamwo/fssql/internal/core/vector"
)

// int64ModuloBatch borrows buffers once and selects flat/constant execution
// before the row loop. Nullable and selected inputs retain SQL NULL/error
// semantics through borrowed views; errors are evaluated only for valid pairs.
func int64ModuloBatch(left, right, out *vector.Vector, count int) error {
	l, _ := left.BorrowFixedWidth()
	r, _ := right.BorrowFixedWidth()
	dst, validity, _ := out.MutableFixedWidth()
	ld, ls, lv := denseInt64Data(left, l, count)
	rd, rs, rv := denseInt64Data(right, r, count)
	if lv && rv {
		for row := 0; row < count; row++ {
			x := int64(binary.LittleEndian.Uint64(ld))
			y := int64(binary.LittleEndian.Uint64(rd))
			if err := checkInt64Modulo(x, y); err != nil {
				return err
			}
			binary.LittleEndian.PutUint64(dst[row*8:], uint64(x%y))
			ld, rd = ld[ls:], rd[rs:]
		}
		return nil
	}
	for row := 0; row < count; row++ {
		a, av := l.Value(row)
		b, bv := r.Value(row)
		if !av || !bv {
			validity.SetValid(row, false)
			continue
		}
		x, y := int64(binary.LittleEndian.Uint64(a)), int64(binary.LittleEndian.Uint64(b))
		if err := checkInt64Modulo(x, y); err != nil {
			return err
		}
		binary.LittleEndian.PutUint64(dst[row*8:], uint64(x%y))
	}
	return nil
}

func checkInt64Modulo(x, y int64) error {
	if y == 0 {
		return fmt.Errorf("SQL expression executor: BIGINT modulo by zero")
	}
	if x == math.MinInt64 && y == -1 {
		return fmt.Errorf("SQL expression executor: BIGINT modulo overflow")
	}
	return nil
}
