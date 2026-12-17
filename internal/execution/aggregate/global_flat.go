package aggregate

import (
	"context"
	"encoding/binary"
	"math"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/semantics"
)

// Flat float SUM/AVG has no representation/type dispatch or buffer acquisition
// in its loop. Other representations keep the existing generic reduction.
func (a *HashAggregate) updateGlobalFlatSum(ctx context.Context, st []byte, b BoundSpec, chunk *vector.DataChunk) (bool, error) {
	if (b.Spec.Kind != Sum && b.Spec.Kind != Avg) || (b.InputType.ID != types.Float && b.InputType.ID != types.Double) {
		return false, nil
	}
	view, ok := chunk.Columns[b.Spec.Input].BorrowFixedWidth()
	if !ok {
		return false, nil
	}
	data, mask, flat := view.FlatData()
	if !flat {
		return false, nil
	}
	total := math.Float64frombits(binary.LittleEndian.Uint64(st[16:24]))
	valid := 0
	allValid := mask.AllValid(chunk.Cardinality)
	if b.InputType.ID == types.Double {
		for row := 0; row < chunk.Cardinality; row++ {
			if row&255 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			if allValid || mask.IsValid(row) {
				total += math.Float64frombits(binary.LittleEndian.Uint64(data[row*8 : row*8+8]))
				valid++
			}
		}
	} else {
		for row := 0; row < chunk.Cardinality; row++ {
			if row&255 == 0 {
				if err := ctx.Err(); err != nil {
					return true, err
				}
			}
			if allValid || mask.IsValid(row) {
				total += float64(math.Float32frombits(binary.LittleEndian.Uint32(data[row*4 : row*4+4])))
				valid++
			}
		}
	}
	if valid == 0 {
		return true, nil
	}
	if b.Spec.Kind == Avg {
		count := binary.LittleEndian.Uint64(st[8:16])
		if uint64(valid) > math.MaxUint64-count {
			return true, semantics.ErrOverflow
		}
		binary.LittleEndian.PutUint64(st[8:16], count+uint64(valid))
	}
	st[0] = 1
	binary.LittleEndian.PutUint64(st[16:24], math.Float64bits(total))
	return true, nil
}

// consumeDoubleStats shares one checked pass for MIN/MAX and optional
// COUNT, SUM or AVG over the same flat DOUBLE column. Start from the
// existing state: accumulating batch partial sums would change rounding.
// Non-flat inputs and other combinations keep the individual kernels.
func (a *HashAggregate) consumeDoubleStats(ctx context.Context, chunk *vector.DataChunk, states []byte) (bool, error) {
	input := a.specs[0].Spec.Input
	var lo, hi, total, count []byte
	average := false
	for ai, bound := range a.specs {
		if bound.InputType.ID != types.Double || bound.Spec.Input != input {
			return false, nil
		}
		st := a.stateAt(states, 0, ai)
		switch bound.Spec.Kind {
		case Min:
			if lo != nil {
				return false, nil
			}
			lo = st
		case Max:
			if hi != nil {
				return false, nil
			}
			hi = st
		case Count:
			if count != nil {
				return false, nil
			}
			count = st
		case Sum, Avg:
			if total != nil {
				return false, nil
			}
			total, average = st, bound.Spec.Kind == Avg
		default:
			return false, nil
		}
	}
	if lo == nil || hi == nil {
		return false, nil
	}
	view, ok := chunk.Columns[input].BorrowFixedWidth()
	if !ok {
		return false, nil
	}
	data, mask, flat := view.FlatData()
	if !flat || len(data)/8 < chunk.Cardinality {
		return false, nil
	}
	seen := lo[0] != 0
	smallest := math.Float64frombits(binary.LittleEndian.Uint64(lo[16:]))
	largest := math.Float64frombits(binary.LittleEndian.Uint64(hi[16:]))
	var sum float64
	if total != nil {
		sum = math.Float64frombits(binary.LittleEndian.Uint64(total[16:]))
	}
	allValid := mask.AllValid(chunk.Cardinality)
	var n uint64
	for row := 0; row < chunk.Cardinality; row++ {
		if row&255 == 0 {
			if err := ctx.Err(); err != nil {
				return true, err
			}
		}
		if !allValid && !mask.IsValid(row) {
			continue
		}
		value := math.Float64frombits(binary.LittleEndian.Uint64(data[row*8:]))
		// Keep the first equal value (including signed zero and NaN payloads).
		if !seen || semantics.CompareFloat64(value, smallest) < 0 {
			smallest = value
		}
		if !seen || semantics.CompareFloat64(value, largest) > 0 {
			largest = value
		}
		if total != nil {
			sum += value
		}
		seen = true
		n++
	}
	if n == 0 {
		return true, nil
	}
	if average {
		prior := binary.LittleEndian.Uint64(total[8:])
		if n > math.MaxUint64-prior {
			return true, semantics.ErrOverflow
		}
		binary.LittleEndian.PutUint64(total[8:], prior+n)
	}
	if total != nil {
		binary.LittleEndian.PutUint64(total[16:], math.Float64bits(sum))
		total[0] = 1
	}
	if count != nil {
		binary.LittleEndian.PutUint64(count[8:], binary.LittleEndian.Uint64(count[8:])+n)
		count[0] = 1
	}
	binary.LittleEndian.PutUint64(lo[16:], math.Float64bits(smallest))
	binary.LittleEndian.PutUint64(hi[16:], math.Float64bits(largest))
	lo[0], hi[0] = 1, 1
	return true, nil
}
