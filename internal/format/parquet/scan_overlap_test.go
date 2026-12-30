package parquet

import (
	"context"
	"encoding/binary"
	"io"
	"testing"
	"time"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/format/scan"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

// TestTwoSmallColumnsParallelOverlapAndGuards 校验两个小列并行预取重叠、低预算并发数回落、以及选择性过滤不冒进整列预取且按统计裁剪。
func TestTwoSmallColumnsParallelOverlapAndGuards(t *testing.T) {
	const rows, pages = 1024, 32
	data := []byte("PAR1")
	tree := &SchemaTree{}
	rg := RowGroup{NumRows: rows * pages}
	for col, name := range []string{"x", "y"} {
		leaf := requiredInt32Leaf()
		leaf.Name, leaf.Path, leaf.Element.Name = name, []string{name}, name
		tree.Leaves = append(tree.Leaves, leaf)
		start := len(data)
		for p := 0; p < pages; p++ {
			body := make([]byte, rows*4)
			for i := 0; i < rows; i++ {
				v := uint32(col*rows + i)
				if p == 5 {
					v = 999999 // 第 5 页全部为 999999，供 Equal 过滤精确命中一页
				}
				binary.LittleEndian.PutUint32(body[i*4:], v)
			}
			zero := int64(0)
			hb, err := EncodePageHeader(PageHeader{Type: PageData, CompressedPageSize: int32(len(body)), UncompressedPageSize: int32(len(body)),
				Data: &DataPageHeader{NumValues: rows, Encoding: EncodingPlain, DefinitionLevelEncoding: EncodingRLE, RepetitionLevelEncoding: EncodingRLE,
					Statistics: &Statistics{NullCount: &zero, MinValue: body[:4], MaxValue: body[len(body)-4:]}}})
			if err != nil {
				t.Fatal(err)
			}
			data = append(data, hb...)
			data = append(data, body...)
		}
		rg.Columns = append(rg.Columns, ColumnChunk{MetaData: &ColumnMetaData{PathInSchema: leaf.Path, Type: TypeInt32, Codec: CodecUncompressed,
			NumValues: rg.NumRows, DataPageOffset: int64(start), TotalCompressedSize: int64(len(data) - start)}})
	}
	uri, _ := vfs.ParseURI("s3://bucket/small.parquet")
	modes := []struct {
		name        string
		limit       int64
		overlap     bool
		filters     []scan.Filter
		produced    int
		wantMaxPeak int
	}{
		{"parallel-overlap", 64 << 20, true, nil, rows * pages, 2},
		{"low-budget", 16 << 20, false, nil, rows * pages, 1}, // 16MiB < 32*1MiB，候选仍登记但预取请求不发出，并发保持 1
		{"selective-filter", 64 << 20, false, []scan.Filter{{Column: "x", Op: scan.Equal, Value: scan.Literal{Type: types.LogicalType{ID: types.Integer}, Int64: 999999}}}, rows, 1},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			driver := &copyPrefetchDriver{data: data}
			if mode.overlap {
				driver.started = make(chan struct{})
			}
			mgr := memory.NewManager(mode.limit)
			scope, bm := mgr.NewScope(), memory.NewBufferManager(nil)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			s, err := NewRowGroupScanner(driver, uri, vfs.ObjectIdentity{ETag: "frozen", Size: int64(len(data))}, tree, rg, []string{"x", "y"}, mode.filters, scope, bm, 1024)
			if err != nil {
				t.Fatal(err)
			}
			s.configureScanReadAhead(true)
			prefetchCols := len(s.prefetch)
			read := 0
			for {
				chunk, err := s.Next(ctx)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				if mode.overlap {
					for c := range chunk.Columns {
						want := c*rows + (read % rows)
						if read/rows == 5 {
							want = 999999
						}
						if v, ok := chunk.Columns[c].Int32(0); !ok || int(v) != want {
							t.Fatalf("col=%d row=%d value=%d want=%d", c, read, v, want)
						}
					}
				}
				read += chunk.Cardinality
				chunk.Release()
			}
			s.Close()
			if read != mode.produced || mgr.Used() != 0 {
				t.Fatalf("produced=%d want=%d mgr.Used=%d", read, mode.produced, mgr.Used())
			}
			if driver.peak != mode.wantMaxPeak {
				t.Fatalf("peak=%d want=%d", driver.peak, mode.wantMaxPeak)
			}
			if mode.filters != nil && prefetchCols != 0 {
				t.Fatalf("selective filter must not register prefetch candidates, got %d", prefetchCols)
			}
			_ = scope.Close()
		})
	}
}
