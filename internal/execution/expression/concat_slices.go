package expression

import (
	"encoding/binary"
	"errors"
	"math"
	"strconv"
	"unicode/utf8"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/function"
	"github.com/steamwo/fssql/internal/sql/binder"
)

// Fuse only bounded concatenations of literals and constant slices of one
// VARCHAR column. No dynamic expression, cast with side effects, or UDF is
// bypassed. The normal path handles larger outputs and all other shapes.
const concatSliceBytes = 256

type concatPiece struct {
	literal       string
	start, length int64
	isSlice       bool
}
type concatSlicePlan struct {
	parts                        [8]concatPiece
	count, column, slices, bound int
}

func sliceLiteral(e *binder.BoundExpression) (int64, bool) {
	if e == nil || !e.Type.Same(types.LogicalType{ID: types.BigInt}) || e.SQLNull {
		return 0, false
	}
	bits := 64
	if e.Kind == binder.BoundCast && len(e.Children) == 1 {
		e = e.Children[0]
		if e == nil || !e.Type.Same(types.LogicalType{ID: types.Integer}) {
			return 0, false
		}
		bits = 32
	}
	if e.Kind != binder.BoundLiteral || e.SQLNull {
		return 0, false
	}
	value, err := strconv.ParseInt(e.Literal, 10, bits)
	return value, err == nil && value > 0
}

func (p *concatSlicePlan) collect(e *binder.BoundExpression, depth int) bool {
	varchar := types.LogicalType{ID: types.Varchar}
	if e == nil || depth >= len(p.parts) || p.count >= len(p.parts) || !e.Type.Same(varchar) || e.SQLNull {
		return false
	}
	switch {
	case e.Kind == binder.BoundLiteral:
		if len(e.Literal) > concatSliceBytes-p.bound {
			return false
		}
		p.parts[p.count] = concatPiece{literal: e.Literal}
		p.bound += len(e.Literal)
	case e.Kind != binder.BoundFunction || e.FunctionKind != function.Scalar:
		return false
	case e.FunctionID == function.ConcatID && len(e.Children) == 2:
		return p.collect(e.Children[0], depth+1) && p.collect(e.Children[1], depth+1)
	case e.FunctionID == function.SubstrID && len(e.Children) == 3:
		col := e.Children[0]
		if col == nil || col.Kind != binder.BoundColumn || col.ColumnIndex < 0 || !col.Type.Same(varchar) ||
			(p.slices != 0 && p.column != col.ColumnIndex) {
			return false
		}
		start, ok := sliceLiteral(e.Children[1])
		if !ok {
			return false
		}
		n, ok := sliceLiteral(e.Children[2])
		if !ok || start > math.MaxInt64-n || n > int64((concatSliceBytes-p.bound)/utf8.UTFMax) {
			return false
		}
		p.parts[p.count] = concatPiece{start: start, length: n, isSlice: true}
		p.bound += int(n) * utf8.UTFMax
		p.column = col.ColumnIndex
		p.slices++
	default:
		return false
	}
	p.count++
	return true
}

// Short identifiers often consist entirely of ASCII. Check them once,
// rather than walking from byte zero for each slice. Longer strings and
// any high bit keep the normal rune and invalid-UTF-8 semantics.
func shortSliceASCII(b []byte) bool {
	if len(b) > 64 {
		return false
	}
	for len(b) >= 8 {
		if binary.LittleEndian.Uint64(b)&0x8080808080808080 != 0 {
			return false
		}
		b = b[8:]
	}
	for _, c := range b {
		if c >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func (e *Executor) executeConcatSlices(expr *binder.BoundExpression, chunk *vector.DataChunk) (*vector.Vector, bool, error) {
	if _, ok := e.Scalars[function.ConcatID]; ok {
		return nil, false, nil
	}
	if _, ok := e.Scalars[function.SubstrID]; ok {
		return nil, false, nil
	}
	var p concatSlicePlan
	if !p.collect(expr, 0) || p.slices < 2 || p.column >= len(chunk.Columns) || chunk.Cardinality == 0 {
		return nil, false, nil
	}
	col := chunk.Columns[p.column]
	if col == nil || !col.Type.Same(expr.Type) || col.Count() != chunk.Cardinality {
		return nil, false, nil
	}
	view, ok := col.BorrowBytes()
	if !ok {
		return nil, false, nil
	}
	out, err := vector.NewFlat(e.Scope, e.Buffers, expr.Type, chunk.Cardinality)
	if err != nil {
		return nil, true, err
	}
	writer, err := out.NewStringBatchWriter()
	if err != nil {
		out.Release()
		return nil, true, err
	}
	var scratch [concatSliceBytes]byte
	for row := 0; row < chunk.Cardinality; row++ {
		text, valid := view.Value(row)
		if !valid {
			out.SetNull(row)
			continue
		}
		data := scratch[:0]
		ascii := shortSliceASCII(text)
		for i := range p.count {
			part := &p.parts[i]
			if !part.isSlice {
				data = append(data, part.literal...)
			} else if ascii {
				if part.start <= int64(len(text)) {
					first := int(part.start - 1)
					data = append(data, text[first:min(first+int(part.length), len(text))]...)
				}
			} else {
				data = append(data, substrBytes(text, part.start, &part.length)...)
			}
		}
		if err := writer.Append(row, data); err != nil {
			writer.Commit()
			out.Release()
			// Growth can need more headroom than the exact-size two-pass
			// concatenation. Never turn that into a new memory-limit failure.
			if errors.Is(err, memory.ErrLimitExceeded) {
				return nil, false, nil
			}
			return nil, true, err
		}
	}
	writer.Commit()
	return out, true, nil
}
