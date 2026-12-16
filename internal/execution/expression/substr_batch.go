package expression

import (
	"encoding/binary"
	"math"
	"unicode/utf8"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/sql/binder"
)

func (e *Executor) executeSubstrBatch(expr *binder.BoundExpression, args []*vector.Vector, count int) (*vector.Vector, bool, error) {
	if (len(args) != 2 && len(args) != 3) || expr.Type.ID != types.Varchar {
		return nil, false, nil
	}
	text, ok := args[0].BorrowBytes()
	if !ok || !args[1].Type.Same(types.LogicalType{ID: types.BigInt}) {
		return nil, false, nil
	}
	start, _ := args[1].BorrowFixedWidth()
	var length vector.FixedWidthView
	if len(args) == 3 {
		if !args[2].Type.Same(types.LogicalType{ID: types.BigInt}) {
			return nil, false, nil
		}
		length, _ = args[2].BorrowFixedWidth()
	}
	out, err := vector.NewFlat(e.Scope, e.Buffers, expr.Type, count)
	if err != nil {
		return nil, true, err
	}
	keep := false
	defer func() {
		if !keep {
			out.Release()
		}
	}()
	if count == 0 {
		keep = true
		return out, true, nil
	}
	writer, err := out.NewStringBatchWriter()
	if err != nil {
		return nil, true, err
	}
	defer writer.Commit()
	for row := 0; row < count; row++ {
		value, valid := text.Value(row)
		position, positionValid := start.Value(row)
		if !valid || !positionValid {
			out.SetNull(row)
			continue
		}
		var size int64
		var sizePtr *int64
		if len(args) == 3 {
			data, valid := length.Value(row)
			if !valid {
				out.SetNull(row)
				continue
			}
			size = int64(binary.LittleEndian.Uint64(data))
			sizePtr = &size
		}
		result := substrBytes(value, int64(binary.LittleEndian.Uint64(position)), sizePtr)
		if err := writer.Append(row, result); err != nil {
			return nil, true, err
		}
	}
	keep = true
	return out, true, nil
}

// substrBytes borrows the selected UTF-8 bytes. The writer copies them into
// owned output storage, avoiding per-row scalar values and rune/string copies.
func substrBytes(text []byte, start int64, length *int64) []byte {
	begin := int64(-1)
	if start > 0 {
		begin = start - 1
	} else if start < 0 {
		begin = int64(countRunesBytes(text)) + start
	}
	end := int64(math.MaxInt64)
	if length != nil {
		if *length <= 0 {
			return nil
		}
		end = begin + *length
	}
	if begin < 0 {
		begin = 0
	}
	if end <= begin {
		return nil
	}
	first := runeByteOffset(text, begin)
	last := first + runeByteOffset(text[first:], end-begin)
	result := text[first:last]
	if !utf8.Valid(result) {
		// The scalar path replaces invalid UTF-8 with U+FFFD during []rune
		// conversion. Keep that behavior on this exceptional path.
		return []byte(substrRunes(string(text), start, length))
	}
	return result
}

func runeByteOffset(text []byte, count int64) int {
	position := 0
	for ; count > 0 && position < len(text); count-- {
		width := 1
		if text[position] >= utf8.RuneSelf {
			_, width = utf8.DecodeRune(text[position:])
		}
		position += width
	}
	return position
}
