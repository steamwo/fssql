package parquet

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

// 测试等长未压缩 V1 页跨预取窗口及同步窗口复用 decodeScratch，并覆盖上下文取消时的清理。
func TestPlainV1DecodeScratchAcrossWindows(t *testing.T) {
	input := append([]byte("PAR1"), headerLookaheadFixture()...)
	for _, mode := range []string{"prefetch", "sync", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			manager := memory.NewManager(64 << 20)
			scope := manager.NewScope()
			// 未压缩 V1 直读路径不应产生 TagParquetCompressed 的中间压缩页分配。
			buffers := memory.NewBufferManager(func(n int) ([]byte, error) {
				if scope.UsedByTag(memory.TagParquetCompressed) > 0 {
					t.Error("出现多余压缩页分配")
				}
				return memory.DefaultAllocator(n)
			})
			uri, _ := vfs.ParseURI("s3://test/scratch.parquet")
			cursor, err := NewColumnCursor(&copyPrefetchDriver{data: input}, uri, vfs.ObjectIdentity{ETag: "frozen", Size: int64(len(input))}, &ColumnMetaData{
				Type: TypeInt32, Codec: CodecUncompressed, NumValues: 96, TotalCompressedSize: int64(len(input)) - 4, DataPageOffset: 4,
			}, requiredInt32Leaf(), scope, buffers)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "prefetch" || mode == "cancel" {
				// 200B 窗口使第二页页体横跨两个预取窗口。
				p := &compressedPrefetch{ctx: ctx, cancel: cancel, c: cursor, size: 200, next: 4}
				cursor.copyPrefetch = p
				p.fill(nil)
			} else if err := cursor.startSequentialWindow(ctx); err != nil {
				t.Fatal(err)
			}
			if mode == "cancel" {
				first, err := cursor.ReadScalar(ctx, 32)
				if err != nil {
					t.Fatal(err)
				}
				first.Release()
				scratch := cursor.decodeScratch
				if scratch == nil {
					t.Fatal("首页消费后未留下 decodeScratch")
				}
				cancel()
				if out, err := cursor.ReadScalar(ctx, 32); !errors.Is(err, context.Canceled) || out != nil {
					t.Fatalf("取消后应返回 context.Canceled 且无输出，实际 out=%v err=%v", out, err)
				}
			} else {
				var outs [3]*vector.Vector
				var firstScratch, secondScratch *memory.Buffer
				for i := 0; i < 3; i++ {
					out, err := cursor.ReadScalar(ctx, 32)
					if err != nil {
						t.Fatal(err)
					}
					outs[i] = out
					if i == 0 {
						firstScratch = cursor.decodeScratch
					}
					if i == 1 {
						secondScratch = cursor.decodeScratch
					}
				}
				if firstScratch == nil || secondScratch != firstScratch {
					t.Fatalf("前两页未复用同一 decodeScratch：%p vs %p", firstScratch, secondScratch)
				}
				for row := 0; row < 32; row++ {
					for page, out := range outs {
						if got, ok := out.Int32(row); !ok || got != int32(page*32+row) {
							t.Fatalf("第 %d 批第 %d 行 = %d/%v", page, row, got, ok)
						}
					}
				}
				for _, out := range outs {
					out.Release()
				}
			}
			cursor.Close()
			if manager.Used() != 0 {
				t.Fatalf("游标关闭后存在内存泄漏：%d", manager.Used())
			}
		})
	}
}

// TestPlainV1PrefetchWindowReclaimAndClose 覆盖 scanReadAhead 下整页落入预取窗口时
// 半页借用窗口、reclaimScanWindow 后继续读取，以及半页提前 Close 释放窗口归零。
func TestPlainV1PrefetchWindowReclaimAndClose(t *testing.T) {
	input := append([]byte("PAR1"), headerLookaheadFixture()...)
	newCursor := func(t *testing.T, ctx context.Context) (*ColumnCursor, *memory.Manager) {
		t.Helper()
		manager := memory.NewManager(64 << 20)
		scope := manager.NewScope()
		uri, _ := vfs.ParseURI("s3://test/window-reclaim.parquet")
		leaf := requiredInt32Leaf()
		c, err := NewColumnCursor(&copyPrefetchDriver{data: input}, uri, vfs.ObjectIdentity{ETag: "frozen", Size: int64(len(input))}, &ColumnMetaData{
			Type: TypeInt32, Codec: CodecUncompressed, NumValues: 96, TotalCompressedSize: int64(len(input)) - 4, DataPageOffset: 4, PathInSchema: leaf.Path,
		}, leaf, scope, memory.NewBufferManager(nil))
		if err != nil {
			t.Fatal(err)
		}
		c.scanReadAhead = true
		c.startPrefetch(ctx, false, nil)
		if c.copyPrefetch == nil {
			t.Fatal("预取未启动")
		}
		return c, manager
	}

	t.Run("半页借用窗口后回收并继续读", func(t *testing.T) {
		ctx := context.Background()
		c, manager := newCursor(t, ctx)
		defer c.Close()
		out, err := c.ReadScalar(ctx, 16) // 只取首个 32 行页的前半页
		if err != nil {
			t.Fatal(err)
		}
		if c.page == nil || c.page.window == nil || c.page.remaining != 16 {
			t.Fatal("预期首个 V1 页整页借用预取窗口且剩余 16 行")
		}
		if c.decodeScratch != nil || c.scope.UsedByTag(memory.TagParquetDecode) != 0 {
			t.Fatalf("借用窗口时不应分配解码页缓冲: scratch=%v decodeUsed=%d", c.decodeScratch != nil, c.scope.UsedByTag(memory.TagParquetDecode))
		}
		for i := 0; i < 16; i++ {
			if got, ok := out.Int32(i); !ok || got != int32(i) {
				t.Fatalf("前批行 %d = %d/%v want %d", i, got, ok, i)
			}
		}
		out.Release()

		if !c.reclaimScanWindow() {
			t.Fatal("reclaimScanWindow 应返回 true")
		}
		if c.page == nil || c.page.window == nil {
			t.Fatal("回收扫描预取后，当前页持有的窗口必须保留到消费结束")
		}
		// 继续读当前页后半批（16..31）及下一页前 16 行（32..47）
		rest1, err := c.ReadScalar(ctx, 16)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 16; i++ {
			if got, ok := rest1.Int32(i); !ok || got != int32(16+i) {
				t.Fatalf("后批前半行 %d = %d/%v want %d", i, got, ok, 16+i)
			}
		}
		rest1.Release()
		rest2, err := c.ReadScalar(ctx, 16)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 16; i++ {
			if got, ok := rest2.Int32(i); !ok || got != int32(32+i) {
				t.Fatalf("后批跨界行 %d = %d/%v want %d", i, got, ok, 32+i)
			}
		}
		rest2.Release()
		c.Close()
		if manager.Used() != 0 {
			t.Fatalf("关闭后受管内存未归零: %d", manager.Used())
		}
	})

	t.Run("第二次游标半页提前Close", func(t *testing.T) {
		ctx := context.Background()
		c, manager := newCursor(t, ctx)
		out, err := c.ReadScalar(ctx, 16) // 第二次游标只读半页即关闭
		if err != nil {
			t.Fatal(err)
		}
		if c.page == nil || c.page.window == nil {
			t.Fatal("半页后应持有窗口")
		}
		out.Release()
		c.Close()
		if c.page != nil || c.copyPrefetch != nil || manager.Used() != 0 {
			t.Fatalf("半页 Close 后仍有残留: page=%v prefetch=%v used=%d", c.page != nil, c.copyPrefetch != nil, manager.Used())
		}
	})
}

// TestWriteStringBatchReserveAndTruncated 覆盖 writeStringBatch 首段已有堆前缀、
// 混合短长值触发 Reserve 精确扩容，以及 >=32 行首值触发的 Reserve 预扫描截断报错。
func TestWriteStringBatchReserveAndTruncated(t *testing.T) {
	manager := memory.NewManager(4 << 20)
	scope := manager.NewScope()
	bm := memory.NewBufferManager(nil)
	encode := func(vals []string) []byte {
		var out []byte
		for _, s := range vals {
			out = append(out, byteArrayValue(s)...)
		}
		return out
	}

	// 初始堆容量 64B：首段写 40B 长值后 used=40、剩余 24B。
	dst, err := vector.NewFlat(scope, bm, types.LogicalType{ID: types.Varchar}, 33)
	if err != nil {
		t.Fatal(err)
	}
	first := strings.Repeat("P", 40)
	if err := dst.SetString(0, first); err != nil {
		t.Fatal(err)
	}
	// 第二批 32 行：首值 2048B 超过剩余 24B 触发 Reserve；混合短内联值和长值。
	values2 := make([]string, 32)
	want := []string{first}
	for i := range values2 {
		if i%3 == 0 {
			values2[i] = strings.Repeat(string(rune('a'+i%26)), 2048)
		} else {
			values2[i] = strings.Repeat("s", 4)
		}
		want = append(want, values2[i])
	}
	s := newValueStream(encode(values2), TypeByteArray, nil)
	if handled, err := s.writeStringBatch(dst, 1, nil, len(values2)); !handled || err != nil {
		t.Fatalf("混合批次写入失败: handled=%v err=%v", handled, err)
	}
	for i, w := range want {
		if got, ok := dst.String(i); !ok || got != w {
			t.Fatalf("row %d 值不匹配: len=%d/%d ok=%v", i, len(got), len(w), ok)
		}
	}
	dst.Release()

	// 独立向量：32 行输入的前 31 条完整（首条 2048B 大值使 Reserve 预扫描全部 32 条），
	// 第 32 条长度头声明大于剩余字节的截断内容，预扫描时即报错且不推进 s.off。
	truncated := encode(values2[:31])
	tail := byteArrayValue("tail-truncated-value")
	truncated = append(truncated, tail[:6]...) // 声明 19 字节但只给 2 字节内容
	sTrunc := newValueStream(truncated, TypeByteArray, nil)
	dst2, err := vector.NewFlat(scope, bm, types.LogicalType{ID: types.Varchar}, 32)
	if err != nil {
		t.Fatal(err)
	}
	defer dst2.Release()
	offBefore := sTrunc.off
	if handled, err := sTrunc.writeStringBatch(dst2, 0, nil, 32); !handled || err == nil {
		t.Fatalf("截断后缀应返回错误: handled=%v err=%v", handled, err)
	}
	if sTrunc.off != offBefore {
		t.Fatalf("失败后流偏移不应推进: got=%d want=%d", sTrunc.off, offBefore)
	}
	// 报错后已分配的堆前缀不影响后续正常读取前 31 条完整值。
	if _, err := sTrunc.writeStringBatch(dst2, 0, nil, 31); err != nil {
		t.Fatalf("恢复后读取前 31 条失败: %v", err)
	}
	for i := range 31 {
		wantV := values2[i]
		if got, ok := dst2.String(i); !ok || got != wantV {
			t.Fatalf("恢复后 row %d 值不匹配", i)
		}
	}
}
