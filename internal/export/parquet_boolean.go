package export

import "github.com/steamwo/fssql/internal/core/vector"

// encodeParquetBooleanPlain borrows the input once and packs the writer's flat
// row-group buffers directly. NULLs consume no bits in the PLAIN value stream.
func encodeParquetBooleanPlain(out *parquetPageBuffer, vec *vector.Vector, start, count int) error {
	view, _ := vec.BorrowFixedWidth()
	data, validity, flat := view.FlatData()
	if !flat {
		var packed byte
		bit := uint(0)
		for row := start; row < start+count; row++ {
			value, valid := view.Value(row)
			if !valid {
				continue
			}
			if value[0] != 0 {
				packed |= 1 << bit
			}
			bit++
			if bit == 8 {
				if err := out.AppendByte(packed); err != nil {
					return err
				}
				packed, bit = 0, 0
			}
		}
		if bit != 0 {
			return out.AppendByte(packed)
		}
		return nil
	}
	allValid := validity.AllValid(start + count)
	validCount := count
	if !allValid {
		validCount = 0
		for row := start; row < start+count; row++ {
			if validity.IsValid(row) {
				validCount++
			}
		}
	}
	if validCount == 0 {
		return nil
	}
	size := (validCount + 7) / 8
	if err := out.Reserve(size); err != nil {
		return err
	}
	packed := out.buffer.Bytes()[out.used : out.used+size]
	clear(packed)
	bit := 0
	for row := start; row < start+count; row++ {
		if !allValid && !validity.IsValid(row) {
			continue
		}
		if data[row] != 0 {
			packed[bit/8] |= 1 << uint(bit%8)
		}
		bit++
	}
	out.used += size
	return nil
}
