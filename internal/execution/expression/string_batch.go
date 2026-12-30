package expression

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/function"
	"github.com/steamwo/fssql/internal/sql/binder"
)

// executeStringBatch 每批借用一次只读输入；注册覆盖仍保留标量参数独立所有权。
func (e *Executor) executeStringBatch(expr *binder.BoundExpression, args []*vector.Vector, count int) (*vector.Vector, bool, error) {
	if _, overridden := e.Scalars[expr.FunctionID]; overridden {
		return nil, false, nil
	}
	switch expr.FunctionID {
	case function.LikeID:
		return e.executeSimpleLikeBatch(expr, args, count)
	case function.SubstrID:
		return e.executeSubstrBatch(expr, args, count)
	case function.LengthID:
		if len(args) != 1 || !expr.Type.Same(types.LogicalType{ID: types.BigInt}) {
			return nil, false, nil
		}
	case function.StrposID:
		if len(args) != 2 || !expr.Type.Same(types.LogicalType{ID: types.BigInt}) {
			return nil, false, nil
		}
	case function.ConcatID:
		if len(args) != 2 || expr.Type.ID != types.Varchar {
			return nil, false, nil
		}
	case function.LowerID, function.UpperID:
		if len(args) != 1 || expr.Type.ID != types.Varchar {
			return nil, false, nil
		}
	default:
		return nil, false, nil
	}
	left, ok := args[0].BorrowBytes()
	if !ok {
		return nil, false, nil
	}
	var right vector.BytesView
	if len(args) == 2 {
		right, ok = args[1].BorrowBytes()
		if !ok {
			return nil, false, nil
		}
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
	switch expr.FunctionID {
	case function.LengthID:
		data, validity, _ := out.MutableFixedWidth()
		for row := 0; row < count; row++ {
			value, valid := left.Value(row)
			if !valid {
				validity.SetValid(row, false)
				continue
			}
			binary.LittleEndian.PutUint64(data[row*8:], uint64(countRunesBytes(value)))
		}
	case function.StrposID:
		data, validity, _ := out.MutableFixedWidth()
		for row := 0; row < count; row++ {
			text, textValid := left.Value(row)
			needle, needleValid := right.Value(row)
			if !textValid || !needleValid {
				validity.SetValid(row, false)
				continue
			}
			binary.LittleEndian.PutUint64(data[row*8:], uint64(strposBytes(text, needle)))
		}
	case function.ConcatID:
		// 仅累计外部堆值，避免 NULL 与内联短字符串导致过早限额。
		heapBytes := uint64(0)
		maxInt := int(^uint(0) >> 1)
		var inlineRef vector.StringRef
		for row := 0; row < count; row++ {
			a, av := left.Value(row)
			b, bv := right.Value(row)
			if !av || !bv {
				continue
			}
			size := uint64(len(a)) + uint64(len(b))
			if size > math.MaxUint32 {
				return nil, true, errors.New("string batch value exceeds uint32 length")
			}
			if size <= uint64(len(inlineRef.Inline)) {
				continue
			}
			if size > uint64(maxInt)-heapBytes {
				return nil, true, errors.New("string batch heap size overflow")
			}
			heapBytes += size
		}
		writer, err := out.NewStringBatchWriter()
		if err != nil {
			return nil, true, err
		}
		defer writer.Commit()
		if err := writer.Reserve(int(heapBytes)); err != nil {
			return nil, true, err
		}
		for row := 0; row < count; row++ {
			a, av := left.Value(row)
			b, bv := right.Value(row)
			if !av || !bv {
				out.SetNull(row)
				continue
			}
			if err := writer.AppendParts(row, a, b); err != nil {
				return nil, true, err
			}
		}
	case function.LowerID, function.UpperID:
		writer, err := out.NewStringBatchWriter()
		if err != nil {
			return nil, true, err
		}
		defer writer.Commit()
		for row := 0; row < count; row++ {
			value, valid := left.Value(row)
			if !valid {
				out.SetNull(row)
				continue
			}
			var converted string
			if expr.FunctionID == function.UpperID {
				converted = upperText(string(value))
			} else {
				converted = strings.ToLower(string(value))
			}
			if err := writer.Append(row, []byte(converted)); err != nil {
				return nil, true, err
			}
		}
	}
	keep = true
	return out, true, nil
}

// simpleLikePattern 让投影和过滤共享模式判定，返回的字面量借用模式缓冲区。
func simpleLikePattern(pattern []byte) ([]byte, func([]byte, []byte) bool) {
	literal := bytes.Trim(pattern, "%")
	// 标量匹配把非法 UTF-8 解码为替换字符。模式含该字符时，字节比较与字符比较可能不同。
	if bytes.IndexAny(literal, "%_") >= 0 || bytes.ContainsRune(literal, utf8.RuneError) {
		return nil, nil
	}
	match := bytes.Equal
	leading := len(pattern) > 0 && pattern[0] == '%'
	trailing := len(pattern) > 0 && pattern[len(pattern)-1] == '%'
	switch {
	case leading && trailing:
		match = bytes.Contains
	case leading:
		match = bytes.HasSuffix
	case trailing:
		match = bytes.HasPrefix
	}
	return literal, match
}

// selectSimpleLike 只处理列与短字面量，直接写入命中行号。长模式沿用受管常量向量。
func (e *Executor) selectSimpleLike(expr *binder.BoundExpression, chunk *vector.DataChunk, rows []int) ([]int, bool, error) {
	if expr.FunctionID != function.LikeID || expr.FunctionKind != function.Scalar || expr.Type.ID != types.Boolean ||
		len(expr.Children) != 2 || chunk == nil || chunk.Cardinality <= 0 {
		return rows, false, nil
	}
	if _, overridden := e.Scalars[expr.FunctionID]; overridden {
		return rows, false, nil
	}
	column, pattern := expr.Children[0], expr.Children[1]
	if column == nil || column.Kind != binder.BoundColumn || column.Type.ID != types.Varchar ||
		column.ColumnIndex < 0 || column.ColumnIndex >= len(chunk.Columns) ||
		pattern == nil || pattern.Kind != binder.BoundLiteral || pattern.Type.ID != types.Varchar || len(pattern.Literal) > 256 {
		return rows, false, nil
	}
	input := chunk.Columns[column.ColumnIndex]
	if input == nil || input.Count() != chunk.Cardinality {
		return rows, false, nil
	}
	literal, match := simpleLikePattern([]byte(pattern.Literal))
	if match == nil {
		return rows, false, nil
	}
	texts, ok := input.BorrowBytes()
	if !ok {
		return rows, false, nil
	}
	for row := 0; row < chunk.Cardinality; row++ {
		if text, valid := texts.Value(row); valid && match(text, literal) {
			rows = append(rows, row)
		}
	}
	return rows, true, nil
}

// executeSimpleLikeBatch 每批只解析一次常量模式，直接比较借用的字节；复杂通配符和 ESCAPE 走标量路径。
func (e *Executor) executeSimpleLikeBatch(expr *binder.BoundExpression, args []*vector.Vector, count int) (*vector.Vector, bool, error) {
	if len(args) != 2 || expr.Type.ID != types.Boolean || args[1].Kind != vector.Constant || count == 0 {
		return nil, false, nil
	}
	texts, ok := args[0].BorrowBytes()
	if !ok {
		return nil, false, nil
	}
	patterns, ok := args[1].BorrowBytes()
	if !ok {
		return nil, false, nil
	}
	pattern, valid := patterns.Value(0)
	if !valid {
		return nil, false, nil
	}
	literal, match := simpleLikePattern(pattern)
	if match == nil {
		return nil, false, nil
	}
	out, err := vector.NewFlat(e.Scope, e.Buffers, expr.Type, count)
	if err != nil {
		return nil, true, err
	}
	data, mask, _ := out.MutableFixedWidth()
	for row := 0; row < count; row++ {
		text, valid := texts.Value(row)
		if !valid {
			mask.SetValid(row, false)
		} else if match(text, literal) {
			data[row] = 1
		} else {
			data[row] = 0
		}
	}
	return out, true, nil
}

func strposBytes(text, needle []byte) int {
	if len(needle) == 0 {
		return 1
	}
	// The scalar implementation compares runes, including replacement runes
	// for invalid UTF-8; preserve that behavior on the exceptional path.
	if !utf8.Valid(text) || !utf8.Valid(needle) {
		return strposRunes(string(text), string(needle))
	}
	position := bytes.Index(text, needle)
	if position < 0 {
		return 0
	}
	return countRunesBytes(text[:position]) + 1
}

// countRunesBytes 批量统计 ASCII 前缀，遇到高位字节后按 UTF-8 解码，保留非法字节的替换字符语义。
func countRunesBytes(data []byte) int {
	count := 0
	for len(data) >= 8 && binary.LittleEndian.Uint64(data)&0x8080808080808080 == 0 {
		count += 8
		data = data[8:]
	}
	for position := 0; position < len(data); count++ {
		if data[position] < utf8.RuneSelf {
			position++
			continue
		}
		_, width := utf8.DecodeRune(data[position:])
		position += width
	}
	return count
}
