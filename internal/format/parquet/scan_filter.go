package parquet

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/format/scan"
	"github.com/steamwo/fssql/internal/semantics"
)

type scanBatchFilter struct {
	column        int
	selectRows    func(*vector.Vector, []int) []int
	source        scan.Filter
	matchesString func([]byte) bool
}

// initFilters 为普通向量与直接页内计数构造同一语义的过滤条件。
func (s *RowGroupScanner) initFilters(filters []scan.Filter, scope *memory.Scope, bm *memory.BufferManager) {
	s.scope, s.buffers = scope, bm
	for _, filter := range filters {
		leaf := findFilterLeaf(s.tree, filter)
		if leaf == nil {
			continue
		}
		for column, reader := range s.readers {
			scalar, ok := reader.(*scalarColumnReader)
			if !ok || scalar.cursor.leaf != leaf {
				continue
			}
			if selectRows := compileScanFilter(scalar.cursor.leaf.Logical, filter); selectRows != nil {
				f := scanBatchFilter{column: column, selectRows: selectRows, source: filter}
				if leaf.Logical.ID == types.Varchar && !leaf.Logical.IsBlob() {
					f.matchesString = stringFilterPredicate(filter)
				}
				s.filters = append(s.filters, f)
			}
		}
	}
}

func comparisonPredicate(op scan.CompareOp) func(int) bool {
	var predicate func(int) bool
	switch op {
	case scan.Equal:
		predicate = func(c int) bool { return c == 0 }
	case scan.NotEqual:
		predicate = func(c int) bool { return c != 0 }
	case scan.LessThan:
		predicate = func(c int) bool { return c < 0 }
	case scan.LessEqual:
		predicate = func(c int) bool { return c <= 0 }
	case scan.GreaterThan:
		predicate = func(c int) bool { return c > 0 }
	case scan.GreaterEqual:
		predicate = func(c int) bool { return c >= 0 }
	default:
		return nil
	}
	return predicate
}

// stringFilterPredicate 编译非 NULL 字符串比较，普通页和字典页共用前缀匹配规则。
func stringFilterPredicate(filter scan.Filter) func([]byte) bool {
	value := []byte(filter.Value.String)
	if filter.Op == scan.HasPrefix {
		return func(data []byte) bool { return bytes.HasPrefix(data, value) }
	}
	if pred := comparisonPredicate(filter.Op); pred != nil {
		return func(data []byte) bool { return pred(bytes.Compare(data, value)) }
	}
	return nil
}

// compileScanFilter 仅编译类型兼容的比较，无法精确执行的条件留给上层过滤。
func compileScanFilter(t types.LogicalType, filter scan.Filter) func(*vector.Vector, []int) []int {
	if filter.Op == scan.IsNull || filter.Op == scan.IsNotNull {
		wantValid := filter.Op == scan.IsNotNull
		return func(v *vector.Vector, rows []int) []int {
			out := rows[:0]
			for _, row := range rows {
				if v.IsValid(row) == wantValid {
					out = append(out, row)
				}
			}
			return out
		}
	}
	if filter.Value.Null {
		return nil
	}
	literal := filter.Value
	timestampLiteral := t.ID == types.TimestampType && literal.Type.ID == types.TimestampType
	if !t.Same(literal.Type) && !(t.ID == types.Integer && literal.Type.ID == types.BigInt && !literal.Type.IsUnsignedInteger()) && !(t.ID == types.Float && literal.Type.ID == types.Double) && !timestampLiteral {
		return nil
	}
	if t.IsUnsignedInteger() || t.IsBlob() {
		return nil
	}
	if t.ID == types.Varchar {
		match := stringFilterPredicate(filter)
		if match == nil {
			return nil
		}
		return func(v *vector.Vector, rows []int) []int {
			view, _ := v.BorrowBytes()
			out := rows[:0]
			for _, row := range rows {
				data, valid := view.Value(row)
				if valid && match(data) {
					out = append(out, row)
				}
			}
			return out
		}
	}
	predicate := comparisonPredicate(filter.Op)
	if predicate == nil {
		return nil
	}
	var compare func([]byte) int
	switch t.ID {
	case types.Boolean:
		value := byte(0)
		if literal.Bool {
			value = 1
		}
		compare = func(data []byte) int { return int(data[0]) - int(value) }
	case types.Integer:
		compare = func(data []byte) int {
			return semantics.CompareInt64(int64(int32(binary.LittleEndian.Uint32(data))), literal.Int64)
		}
	case types.DateType:
		value := literal.Int64
		compare = func(data []byte) int {
			return semantics.CompareInt64(int64(int32(binary.LittleEndian.Uint32(data))), value)
		}
	case types.BigInt:
		compare = func(data []byte) int {
			return semantics.CompareInt64(int64(binary.LittleEndian.Uint64(data)), literal.Int64)
		}
	case types.TimestampType:
		boundary, ok := convertTimestampFilterLiteral(literal, t)
		if !ok {
			return nil
		}
		compare = func(data []byte) int {
			return semantics.CompareInt64(int64(binary.LittleEndian.Uint64(data)), boundary.Int64)
		}
	case types.Float:
		compare = func(data []byte) int {
			return semantics.CompareFloat64(float64(math.Float32frombits(binary.LittleEndian.Uint32(data))), literal.Float64)
		}
	case types.Double:
		compare = func(data []byte) int {
			return semantics.CompareFloat64(math.Float64frombits(binary.LittleEndian.Uint64(data)), literal.Float64)
		}
	default:
		return nil
	}
	return func(v *vector.Vector, rows []int) []int {
		view, _ := v.BorrowFixedWidth()
		out := rows[:0]
		if data, validity, flat := view.FlatData(); flat && validity.AllValid(v.Count()) {
			width, _ := v.Type.FixedSize()
			for _, row := range rows {
				if row >= 0 && row < v.Count() && predicate(compare(data[row*width:(row+1)*width])) {
					out = append(out, row)
				}
			}
			return out
		}
		for _, row := range rows {
			data, valid := view.Value(row)
			if valid && predicate(compare(data)) {
				out = append(out, row)
			}
		}
		return out
	}
}

// nextFiltered 逐批过滤，纯字符串计数可在页尾提前结束一批，避免跨页时物化整列。
func (s *RowGroupScanner) nextFiltered(ctx context.Context) (*vector.DataChunk, error) {
	for s.position < s.rowGroup.NumRows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rows := int(min(int64(s.batchSize), s.rowGroup.NumRows-s.position))
		first := s.filters[0]
		cursor := s.readers[first.column].(*scalarColumnReader).cursor
		var skipped, available int64
		for _, filter := range s.filters {
			if filter.column != first.column {
				continue
			}
			var err error
			skipped, available, err = cursor.pruneFilterPage(ctx, filter.source)
			if err != nil {
				return nil, err
			}
			if skipped > 0 {
				break
			}
		}
		if skipped > 0 {
			s.position += skipped
			continue
		}
		if available > 0 {
			rows = int(min(int64(rows), available))
		}
		if s.countRows && cursor.leaf.Logical.ID == types.Varchar && canCountPlainStrings(s.filters) {
			if cursor.scanReadAhead && cursor.page == nil {
				if err := cursor.loadPage(ctx); err != nil {
					return nil, err
				}
			}
			if page := cursor.page; page != nil && page.remaining > 0 {
				rows = min(rows, page.remaining)
			}
			n, handled, err := cursor.filterPlainStrings(ctx, rows, "", s.filters)
			if err != nil {
				return nil, err
			}
			if handled {
				s.position += int64(rows)
				s.rowsProduced += int64(n)
				if n == 0 {
					continue
				}
				return &vector.DataChunk{Cardinality: n}, nil
			}
		}
		// A point lookup often rejects thousands of complete batches. Inspect
		// PLAIN string bytes before allocating a vector, heap or selection.
		if first.source.Op == scan.Equal && cursor.leaf.Logical.ID == types.Varchar {
			rejected, err := cursor.rejectPlainStringBatch(ctx, rows, first.source.Value.String)
			if err != nil {
				return nil, err
			}
			if rejected {
				s.position += int64(rows)
				continue
			}
		}
		columns := make([]*vector.Vector, len(s.readers))
		var selected [vector.DefaultVectorSize]int
		for i := 0; i < rows; i++ {
			selected[i] = i
		}
		selection := selected[:rows]
		fail := func(err error) (*vector.DataChunk, error) { releaseRuntimeColumns(columns); return nil, err }
		for _, filter := range s.filters {
			if columns[filter.column] == nil {
				reader := s.readers[filter.column].(*scalarColumnReader)
				if err := reader.cursor.skipScalar(ctx, s.position-reader.RowPosition()); err != nil {
					return fail(err)
				}
				col, err := reader.Read(ctx, rows)
				if err != nil {
					return fail(err)
				}
				columns[filter.column] = col
			}
			selection = filter.selectRows(columns[filter.column], selection)
			if len(selection) == 0 {
				break
			}
		}
		if len(selection) == 0 {
			releaseRuntimeColumns(columns)
			s.position += int64(rows)
			continue // Payload readers stay unopened until a later batch matches.
		}
		if s.countRows {
			releaseRuntimeColumns(columns)
			s.position += int64(rows)
			s.rowsProduced += int64(len(selection))
			return &vector.DataChunk{Cardinality: len(selection)}, nil
		}
		for column, reader := range s.readers {
			var col *vector.Vector
			var err error
			if columns[column] != nil {
				if len(selection) == rows {
					continue
				}
				col, err = vector.CopySelection(s.scope, s.buffers, columns[column], selection)
				columns[column].Release()
				columns[column] = nil
			} else if scalar, ok := reader.(*scalarColumnReader); ok {
				if err = scalar.cursor.skipScalar(ctx, s.position-reader.RowPosition()); err == nil {
					col, err = scalar.cursor.readSelected(ctx, rows, selection)
				}
			} else {
				// Nested reconstruction retains its checked reader contract.
				for reader.RowPosition() < s.position && err == nil {
					var discarded *vector.Vector
					discarded, err = reader.Read(ctx, int(min(int64(s.batchSize), s.position-reader.RowPosition())))
					if discarded != nil {
						discarded.Release()
					}
				}
				if err == nil {
					var full *vector.Vector
					full, err = reader.Read(ctx, rows)
					if err == nil {
						if len(selection) == rows {
							col = full
						} else {
							col, err = vector.NewOwnedDictionary(s.scope, full, vector.SelectionFromRows(selection))
						}
						if err == nil {
							full = nil
						}
					}
					if full != nil {
						full.Release()
					}
				}
			}
			if err != nil {
				return fail(err)
			}
			columns[column] = col
		}
		chunk, err := vector.NewDataChunk(columns...)
		if err != nil {
			return fail(err)
		}
		s.position += int64(rows)
		s.rowsProduced += int64(len(selection))
		for _, reader := range s.readers {
			if reader.RowPosition() != s.position {
				chunk.Release()
				return nil, fmt.Errorf("parquet: filtered columns lost row alignment")
			}
		}
		return chunk, nil
	}
	return nil, io.EOF
}

// rejectPlainStringBatch only commits a checked, all-miss batch. A possible
// match, dictionary page or cross-page batch uses normal materialization with
// the original levels and value offsets. SQL equality never selects NULL.
func (c *ColumnCursor) rejectPlainStringBatch(ctx context.Context, rows int, literal string) (bool, error) {
	_, rejected, err := c.filterPlainStrings(ctx, rows, literal, nil)
	return rejected, err
}

func canCountPlainStrings(filters []scanBatchFilter) bool {
	for _, f := range filters {
		if f.column != filters[0].column || f.matchesString == nil {
			return false
		}
	}
	return len(filters) != 0
}

// filterPlainStrings 从页内统计非 NULL 值。等值预判遇到候选行时保持原有游标位置。
func (c *ColumnCursor) filterPlainStrings(ctx context.Context, rows int, literal string, filters []scanBatchFilter) (int, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if rows <= 0 || rows > vector.DefaultVectorSize || c.hasPending || c.leaf.MaxRep != 0 || c.meta.Type != TypeByteArray || c.leaf.Logical.IsBlob() {
		return 0, false, nil
	}
	if c.page == nil {
		if err := c.loadPage(ctx); err != nil {
			return 0, false, err
		}
	}
	p := c.page
	if p == nil || p.values == nil || p.remaining < rows || p.values.physical != TypeByteArray {
		return 0, false, nil
	}
	// Preview the levels, including a possibly partial hybrid run. The page
	// owns the underlying bytes; only the read cursors need to be copied.
	def := *p.def
	var hybrid hybridStream
	if def.hybrid != nil {
		hybrid = *def.hybrid
		def.hybrid = &hybrid
	}
	defined := rows
	if def.definedPrefix(rows) == rows {
		def.consumeDefined(rows)
	} else {
		var positions [vector.DefaultVectorSize]int
		var err error
		defined, err = def.readValidity(nil, 0, rows, positions[:0])
		if err != nil {
			return 0, false, err
		}
	}
	matches := 0
	data, off := p.values.data, p.values.off
values:
	for i := 0; i < defined; i++ {
		value, next, err := plainByteArrayAt(data, off)
		if err != nil {
			return 0, false, err
		}
		off = next
		if filters == nil {
			if string(value) == literal {
				return 0, false, nil
			}
			continue
		}
		for j := range filters {
			if !filters[j].matchesString(value) {
				continue values
			}
		}
		matches++
	}
	if p.def.hybrid != nil {
		*p.def.hybrid = hybrid
	} else {
		p.def.bitPos = def.bitPos
	}
	p.values.off = off
	c.finishScalarBatch(rows, defined)
	return matches, true, nil
}
