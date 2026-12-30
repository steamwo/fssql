package parquet

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

// windowReuseDriver 在预取驱动基础上支持 r.Reuse 原地覆写并统计覆写次数。
type windowReuseDriver struct {
	*copyPrefetchDriver              // 提供原始列数据和普通读取路径。
	reuseWrites         atomic.Int64 // 成功复用覆写的窗口次数。
}

// ReadRange 支持 r.Reuse 原地覆写并统计实际覆写次数。
func (d *windowReuseDriver) ReadRange(ctx context.Context, r vfs.RangeRequest, s *memory.Scope, bm *memory.BufferManager) (vfs.RangeResult, error) {
	if r.Reuse != nil && r.Reuse.CanReuse(s, r.Tag, int(r.Length)) {
		d.reuseWrites.Add(1)
		copy(r.Reuse.Bytes(), d.data[r.Offset:r.Offset+r.Length])
		return vfs.RangeResult{Buffer: r.Reuse}, nil
	}
	return d.copyPrefetchDriver.ReadRange(ctx, r, s, bm)
}

// TestWindowReuseScanReadAhead 覆盖 scanReadAhead=true、页头跨界重读及页体跨多窗口时旧窗口被覆写。
func TestWindowReuseScanReadAhead(t *testing.T) {
	const rows, pages = 40000, 8
	data := []byte("PAR1")
	page0Len := 0
	for page := 0; page < pages; page++ {
		body := make([]byte, rows*4)
		for row := 0; row < rows; row++ {
			binary.LittleEndian.PutUint32(body[row*4:], uint32(page*rows+row))
		}
		hdr := cursorDataPageHeader(rows, len(body), EncodingPlain)
		if page == 0 {
			page0Len = len(hdr) + len(body)
		}
		data = append(append(data, hdr...), body...)
	}
	// 第一种窗口只容纳第二页页头的前 5 字节，第二种窗口让单页页体跨越多个窗口。
	for _, winSize := range []int64{int64(page0Len) + 5, 64 << 10} {
		mgr := memory.NewManager(64 << 20)
		scope, bm := mgr.NewScope(), memory.NewBufferManager(nil)
		uri, _ := vfs.ParseURI("s3://bucket/window-reuse.parquet")
		leaf := requiredInt32Leaf()
		meta := &ColumnMetaData{Type: TypeInt32, Codec: CodecUncompressed, NumValues: rows * pages, TotalCompressedSize: int64(len(data) - 4), DataPageOffset: 4, PathInSchema: leaf.Path}
		drv := &windowReuseDriver{copyPrefetchDriver: &copyPrefetchDriver{data: data}}
		cursor, err := NewColumnCursor(drv, uri, vfs.ObjectIdentity{ETag: "frozen", Size: int64(len(data))}, meta, leaf, scope, bm)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cursor.scanReadAhead = true
		child, pcancel := context.WithCancel(ctx)
		cursor.copyPrefetch = &compressedPrefetch{ctx: child, cancel: pcancel, c: cursor, size: winSize, next: 4}
		cursor.copyPrefetch.fill(nil)
		seen := 0
		for seen < rows*pages {
			out, err := cursor.ReadScalar(ctx, 1024)
			if err != nil {
				t.Fatalf("win=%d 读取失败: %v", winSize, err)
			}
			n := out.Count()
			for r := 0; r < n; r++ {
				v, ok := out.Int32(r)
				if !ok || v != int32(seen+r) {
					out.Release()
					t.Fatalf("win=%d 行 %d 数据错误", winSize, seen+r)
				}
			}
			out.Release()
			seen += n
		}
		cursor.Close()
		cancel()
		if seen != rows*pages || drv.reuseWrites.Load() == 0 || mgr.Used() != 0 {
			t.Fatalf("win=%d 异常: seen=%d reuse=%d leak=%d", winSize, seen, drv.reuseWrites.Load(), mgr.Used())
		}
	}
}

// tailFaultDriver 包装 windowReuseDriver，允许对指定起始偏移注入错误以测试复用缓冲的回收。
type tailFaultDriver struct {
	*windowReuseDriver
	failAt int64
}

// ReadRange 在命中 failAt 时返回错误，否则交由 windowReuseDriver 覆写或拷贝。
func (d *tailFaultDriver) ReadRange(ctx context.Context, r vfs.RangeRequest, s *memory.Scope, bm *memory.BufferManager) (vfs.RangeResult, error) {
	if r.Offset == d.failAt {
		return vfs.RangeResult{}, errors.New("injected tail read failure")
	}
	return d.windowReuseDriver.ReadRange(ctx, r, s, bm)
}

// TestWindowReuseTailWindowsAndRelease 用略超 8MiB 的 4 段页验证跨行组窗口复用（末段余数与不等长窗口处理）、前组输出不被后组覆写污染，以及失败和 Close 释放全部窗口。
func TestWindowReuseTailWindowsAndRelease(t *testing.T) {
	const rows = (2 << 20) + 1 // 1 个页，body 略超 8MiB，加页头后裸范围切成 4 段（第 2 段略短）
	body := make([]byte, rows*4)
	for i := range rows {
		binary.LittleEndian.PutUint32(body[i*4:], uint32(0x3C000000|i))
	}
	data := append([]byte("PAR1"), cursorDataPageHeader(rows, len(body), EncodingPlain)...)
	data = append(data, body...)
	span := int64(len(data)) - 4
	if span%4 == 0 { // 若总长整除 4 则补 1 字节，同步追加到 data 保证不越界并产生余数段
		data = append(data, 0)
		span++
	}

	newCursor := func(drv vfs.Driver, scope *memory.Scope, bm *memory.BufferManager, n int64) *ColumnCursor {
		uri, _ := vfs.ParseURI("s3://bucket/tail-reuse.parquet")
		leaf := requiredInt32Leaf()
		meta := &ColumnMetaData{Type: TypeInt32, Codec: CodecUncompressed, NumValues: rows, TotalCompressedSize: n, DataPageOffset: 4, PathInSchema: leaf.Path}
		c, err := NewColumnCursor(drv, uri, vfs.ObjectIdentity{ETag: "frozen", Size: int64(len(data))}, meta, leaf, scope, bm)
		if err != nil {
			t.Fatal(err)
		}
		c.scanReadAhead = true
		c.cachedHeaderAt, c.cachedHeaderLen = 4, 1 // 模拟已知页头，窗口切换后直接复用退出回看范围的旧窗口
		return c
	}

	t.Run("跨行组窗口复用与前组输出不被污染", func(t *testing.T) {
		mgr := memory.NewManager(256 << 20)
		scope, bm := mgr.NewScope(), memory.NewBufferManager(nil)
		drv := &windowReuseDriver{copyPrefetchDriver: &copyPrefetchDriver{data: data}}

		c1 := newCursor(drv, scope, bm, span)
		c1.startPrefetch(context.Background(), false, nil)
		out1 := make([]byte, span)
		if err := c1.copyPrefetch.readInto(context.Background(), 4, out1); err != nil {
			t.Fatalf("行组1 readInto 失败: %v", err)
		}
		want1 := append([]byte(nil), data[4:4+span]...)
		if !bytes.Equal(out1, want1) {
			t.Fatal("行组1 输出与源数据不一致")
		}
		win := c1.copyPrefetch.takeScanWindows()
		c1.Close()
		if len(win) != 2 {
			t.Fatalf("行组1 应交回 2 个等长可复用窗口，实际 len=%d", len(win))
		}
		if mgr.Used() == 0 {
			t.Fatal("已转交的窗口不应在行组1 Close 后释放预算")
		}

		// 修改源数据首字节，验证行组2 读到新数据而行组1 已拷出的 out1 保持不变。
		data[4] ^= 0xFF
		defer func() { data[4] ^= 0xFF }()

		c2 := newCursor(drv, scope, bm, span)
		reuseBefore := drv.reuseWrites.Load()
		c2.startPrefetch(context.Background(), false, win)
		out2 := make([]byte, span)
		if err := c2.copyPrefetch.readInto(context.Background(), 4, out2); err != nil {
			t.Fatalf("行组2 readInto 失败: %v", err)
		}
		c2.Close()
		if gotDelta := drv.reuseWrites.Load() - reuseBefore; gotDelta < 2 {
			t.Fatalf("跨组窗口覆写次数增量=%d，期望至少 2（跨组首段 1 + 组内末段 1）", gotDelta)
		}
		want2 := append([]byte(nil), data[4:4+span]...)
		if !bytes.Equal(out2, want2) || out2[0] == want1[0] {
			t.Fatal("行组2 未读到修改后的新字节")
		}
		if !bytes.Equal(out1, want1) {
			t.Fatal("行组2 覆写窗口污染了行组1 的输出")
		}
		if mgr.Used() != 0 {
			t.Fatalf("两组 Close 后受管内存未归零: %d", mgr.Used())
		}
		if err := scope.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("读取失败释放全部窗口", func(t *testing.T) {
		mgr := memory.NewManager(256 << 20)
		scope, bm := mgr.NewScope(), memory.NewBufferManager(nil)
		wdrv := &windowReuseDriver{copyPrefetchDriver: &copyPrefetchDriver{data: data}}
		cTmp := newCursor(wdrv, scope, bm, span)
		failOffset := 4 + cTmp.prefetchSize(false, int64(200<<20))
		cTmp.Close()
		fdrv := &tailFaultDriver{windowReuseDriver: wdrv, failAt: failOffset}
		c := newCursor(fdrv, scope, bm, span)
		c.startPrefetch(context.Background(), false, nil)
		readErr := c.copyPrefetch.readInto(context.Background(), 4, make([]byte, span))
		c.Close()
		if readErr == nil {
			t.Fatal("注入读取失败必须返回非 nil error")
		}
		if mgr.Used() != 0 {
			t.Fatalf("读取失败后受管内存未释放: %d", mgr.Used())
		}
		if err := scope.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
