package export

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/format/parquet"
)

// TestParquetRowGroupByteBudget 验证批次跨越字节边界时按载荷刷新，并保留所有输入行
func TestParquetRowGroupByteBudget(t *testing.T) {
	for _, variable := range []bool{false, true} {
		scope := memory.NewManager(1 << 20).NewScope()
		buffers := memory.NewBufferManager(nil)
		typ := types.LogicalType{ID: types.BigInt}
		if variable {
			typ.ID = types.Varchar
		}
		sink := &captureSink{}
		writer, err := NewParquetWriter([]Column{{Name: "v", Type: typ}}, ParquetWriteOptions{RowGroupRows: 128, RowGroupBytes: 128}, scope, buffers, sink)
		if err != nil {
			t.Fatal(err)
		}
		values := newVector(t, scope, buffers, typ, 20)
		for row := 0; row < 20; row++ {
			if variable {
				if err := values.SetString(row, "a moderately wide value that exceeds the inline slot"); err != nil {
					t.Fatal(err)
				}
			} else {
				values.SetInt64(row, int64(row))
			}
		}
		chunk, _ := vector.NewDataChunk(values)
		if err := writer.WriteChunk(context.Background(), chunk); err != nil {
			t.Fatal(err)
		}
		chunk.Release()
		if _, err := writer.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		data := sink.buf.Bytes()
		footerSize := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
		meta, err := parquet.DecodeFileMetaData(data[len(data)-8-footerSize : len(data)-8])
		if err != nil || meta.NumRows != 20 || len(meta.RowGroups) < 2 {
			t.Fatalf("variable=%v rows=%d groups=%d err=%v", variable, meta.NumRows, len(meta.RowGroups), err)
		}
		var total int64
		for _, group := range meta.RowGroups {
			if group.NumRows <= 0 || group.NumRows > 16 || (variable && group.NumRows != 1) {
				t.Fatalf("unexpected byte-bounded group: variable=%v rows=%d", variable, group.NumRows)
			}
			total += group.NumRows
		}
		if total != 20 || scope.Used() != 0 {
			t.Fatalf("total=%d managed memory=%d", total, scope.Used())
		}
	}
}

// TestParquetDefaultRowGroups 验证默认目标独立于执行向量大小，低内存预算仍可完成输出
func TestParquetDefaultRowGroups(t *testing.T) {
	for _, budget := range []int64{1 << 20, 32 << 20} {
		scope := memory.NewManager(budget).NewScope()
		buffers := memory.NewBufferManager(nil)
		sink := &captureSink{}
		typ := types.LogicalType{ID: types.BigInt}
		writer, err := NewParquetWriter([]Column{{Name: "id", Type: typ}}, ParquetWriteOptions{}, scope, buffers, sink)
		if err != nil {
			t.Fatal(err)
		}
		values := newVector(t, scope, buffers, typ, vector.DefaultVectorSize)
		for row := 0; row < vector.DefaultVectorSize; row++ {
			values.SetInt64(row, int64(row))
		}
		chunk, _ := vector.NewDataChunk(values)
		for batch := 0; batch < 61; batch++ {
			if err := writer.WriteChunk(context.Background(), chunk); err != nil {
				t.Fatal(err)
			}
		}
		chunk.Release()
		if _, err := writer.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		data := sink.buf.Bytes()
		footerSize := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
		meta, err := parquet.DecodeFileMetaData(data[len(data)-8-footerSize : len(data)-8])
		if err != nil || meta.NumRows != 61*vector.DefaultVectorSize || scope.Used() != 0 || scope.Peak() > budget {
			t.Fatalf("rows=%d used=%d peak=%d budget=%d err=%v", meta.NumRows, scope.Used(), scope.Peak(), budget, err)
		}
		if budget == 32<<20 && (len(meta.RowGroups) != 2 || meta.RowGroups[0].NumRows != 122880) {
			t.Fatalf("default layout: groups=%d first=%d", len(meta.RowGroups), meta.RowGroups[0].NumRows)
		}
	}
}

// TestParquetSmallResultDoesNotAllocateFullTarget 验证小结果不预分配完整默认行组
func TestParquetSmallResultDoesNotAllocateFullTarget(t *testing.T) {
	scope := memory.NewManager(64 << 20).NewScope()
	writer, err := NewParquetWriter([]Column{{Name: "id", Type: types.LogicalType{ID: types.BigInt}}}, ParquetWriteOptions{}, scope, memory.NewBufferManager(nil), &captureSink{})
	if err != nil {
		t.Fatal(err)
	}
	if writer.rowGroupCapacity != 122880 || writer.allocatedRows != vector.DefaultVectorSize || scope.Used() > 64<<10 || scope.Peak() > 64<<10 {
		t.Fatalf("target=%d allocated=%d used=%d peak=%d", writer.rowGroupCapacity, writer.allocatedRows, scope.Used(), scope.Peak())
	}
	if _, err := writer.Close(context.Background()); err != nil || scope.Used() != 0 {
		t.Fatalf("close=%v used=%d", err, scope.Used())
	}
}
