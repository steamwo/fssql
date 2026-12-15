package export

import (
	"math"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
)

// parquetRowGroupCapacity 在分配前为字节目标和编码工作区预留空间，显式固定行组保持严格预算校验
func parquetRowGroupCapacity(schema []Column, opts ParquetWriteOptions, scope *memory.Scope) (int, int64, error) {
	if opts.RowGroupBytes == 0 {
		return opts.RowGroupRows, 0, checkParquetRowGroupBudget(schema, opts.RowGroupRows, scope)
	}
	var rowBytes int64
	for _, column := range schema {
		width, _ := column.Type.FixedSize()
		if column.Type.ID == types.Varchar {
			width = 24
		}
		rowBytes += int64(width)
	}
	if rowBytes <= 0 || rowBytes > math.MaxInt64/4 {
		return 0, 0, memory.ErrLimitExceeded
	}
	rows := int(min(int64(opts.RowGroupRows), math.MaxInt64/rowBytes/4, max(int64(1), opts.RowGroupBytes/rowBytes)))
	byteLimit := opts.RowGroupBytes
	if available := scope.Available(); available >= 0 {
		if available < rowBytes*4 {
			return 0, 0, memory.ErrLimitExceeded
		}
		rows = min(rows, int(available/(rowBytes*4)))
		byteLimit = min(byteLimit, available/4)
	}
	return rows, byteLimit, nil
}

// parquetChunkBytes 估算输入片段的固定槽位与外部字符串载荷，不复制字符串数据
func parquetChunkBytes(chunk *vector.DataChunk, start, count int) int64 {
	var size int64
	for _, column := range chunk.Columns {
		if column.Type.ID != types.Varchar {
			width, _ := column.Type.FixedSize()
			size += int64(count) * int64(width)
			continue
		}
		size += int64(count) * 24
		for row := start; row < start+count; row++ {
			ref, _, valid := column.StringRefAt(row)
			if valid && ref.External {
				size += int64(ref.Length)
			}
		}
	}
	return size
}

// parquetChunkPrefix 在复制前限制片段载荷，仅空行组允许接收一个超过软目标的完整行
func parquetChunkPrefix(chunk *vector.DataChunk, start, count int, remaining int64, allowOversize bool) (int, int64) {
	if size := parquetChunkBytes(chunk, start, count); size <= remaining {
		return count, size
	}
	var size int64
	for taken := 0; taken < count; taken++ {
		rowSize := parquetChunkBytes(chunk, start+taken, 1)
		if rowSize > remaining-size {
			if taken == 0 && allowOversize {
				return 1, rowSize
			}
			return taken, size
		}
		size += rowSize
	}
	return count, size
}

// ensureRowGroupCapacity 按几何级数扩展向量，避免小结果集预分配整个行组目标
func (w *ParquetWriter) ensureRowGroupCapacity(required int) error {
	if required <= w.allocatedRows {
		return nil
	}
	capacity := min(w.rowGroupCapacity, max(required, w.allocatedRows*2))
	for _, column := range w.rows {
		if err := column.GrowFlat(capacity); err != nil {
			return err
		}
	}
	w.allocatedRows = capacity
	return nil
}
