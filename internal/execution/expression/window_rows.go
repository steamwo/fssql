package expression

import (
	"fmt"
	"math/big"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
)

// rowsWindowSum retains at most N+1 numeric values in managed storage. Integer
// sums add/remove exact values. Floating sums use a tree so expired NaN/Inf and
// large values cannot permanently contaminate later frames through subtraction.
type rowsWindowSum struct {
	values                      *vector.Vector
	capacity, size, next, valid int
	floating                    bool
}

func (w *rowsWindowSum) release() {
	if w.values != nil {
		w.values.Release()
		w.values = nil
	}
}

func (w *rowsWindowSum) reset() {
	w.size, w.next, w.valid = 0, 0, 0
	if w.values != nil {
		w.values.SetAllNull()
	}
}

func rowsFloatValue(v *vector.Vector, index int) float64 {
	x, _ := v.Float64(index)
	return x // NULL leaves contribute zero.
}

func (w *rowsWindowSum) grow(e *Executor, typ types.LogicalType, width int) error {
	capacity := min(width, max(1, w.capacity)*2)
	if w.capacity == 0 {
		capacity = min(width, 64)
	}
	w.floating = typ.ID == types.Float || typ.ID == types.Double
	// Guard both tree indexing and vector byte-size arithmetic before allocation.
	if capacity > int(^uint(0)>>1)/32 {
		return fmt.Errorf("expression: ROWS frame buffer is too large")
	}
	count := capacity
	if w.floating {
		typ = types.LogicalType{ID: types.Double}
		count *= 2
	}
	next, err := vector.NewFlat(e.Scope, e.Buffers, typ, count)
	if err != nil {
		return err
	}
	next.SetAllNull()
	for i := 0; i < w.size; i++ {
		from, to := i, i
		if w.floating {
			from += w.capacity
			to += capacity
		}
		if err := vector.CopyValue(w.values, from, next, to); err != nil {
			next.Release()
			return err
		}
	}
	if w.floating {
		for i := capacity - 1; i > 0; i-- {
			next.SetFloat64(i, rowsFloatValue(next, 2*i)+rowsFloatValue(next, 2*i+1))
		}
	}
	w.release()
	w.values, w.capacity, w.next = next, capacity, w.size
	return nil
}

func (w *rowsWindowSum) push(e *Executor, s *windowState, src *vector.Vector, row, width int) error {
	if w.size == w.capacity && w.capacity < width {
		if err := w.grow(e, src.Type, width); err != nil {
			return err
		}
	}
	index := w.next
	if w.floating {
		index += w.capacity
	}
	if w.size == width {
		if w.values.IsValid(index) {
			w.valid--
			if !w.floating {
				x, err := scalarFromVector(w.values, index)
				if err != nil {
					return err
				}
				s.intSum.Sub(&s.intSum, windowIntegerValue(x))
			}
		}
	} else {
		w.size++
	}
	x, err := scalarFromVector(src, row)
	if err != nil {
		return err
	}
	if x.Valid {
		w.valid++
	}
	if w.floating {
		if err := writeScalarValue(w.values, index, w.values.Type, x); err != nil {
			return err
		}
		for i := index / 2; i > 0; i /= 2 {
			w.values.SetFloat64(i, rowsFloatValue(w.values, 2*i)+rowsFloatValue(w.values, 2*i+1))
		}
		s.floatSum = rowsFloatValue(w.values, 1)
		// DuckDB accumulates short frames in input order. A ring/tree order can
		// change cancellation (1e16 + -1e16 + 1 must produce 1, not 0).
		if width <= 16 {
			s.floatSum = 0
			start := 0
			if w.size == width {
				start = (w.next + 1) % w.capacity
			}
			for i := 0; i < w.size; i++ {
				s.floatSum += rowsFloatValue(w.values, w.capacity+(start+i)%w.capacity)
			}
		}
	} else {
		if err := vector.CopyValue(src, row, w.values, index); err != nil {
			return err
		}
		if x.Valid {
			s.intSum.Add(&s.intSum, windowIntegerValue(x))
		}
	}
	w.next = (w.next + 1) % w.capacity
	return nil
}

// windowIntegerValue preserves unsigned and DECIMAL/HUGEINT precision.
func windowIntegerValue(x ScalarValue) *big.Int {
	if x.Type.IsUnsignedInteger() {
		return new(big.Int).SetUint64(x.Uint64)
	}
	if x.Type.ID == types.HugeInt || x.Type.ID == types.Decimal {
		return int128Big(x.Int128)
	}
	return big.NewInt(x.Int64)
}
