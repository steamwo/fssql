package scan

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

// TestLineReadAheadRecycleWindows 覆盖连续 4 次窗口交替复用及取消、回调拒绝非空 reuse 时的无泄漏回收。
func TestLineReadAheadRecycleWindows(t *testing.T) {
	const win = int64(1 << 20)
	for _, honor := range []bool{true, false} {
		mgr := memory.NewManager(256 << 20)
		scope, bm := mgr.NewScope(), memory.NewBufferManager(nil)
		var reused atomic.Int32
		read := func(ctx context.Context, off, n int64, reuse *memory.Buffer) (vfs.RangeResult, error) {
			if err := ctx.Err(); err != nil {
				return vfs.RangeResult{}, err
			}
			b := reuse
			if b == nil || !honor || !b.CanReuse(scope, memory.TagNetworkBuffer, int(n)) {
				var err error
				b, err = bm.Allocate(scope, memory.TagNetworkBuffer, int(n))
				if err != nil {
					return vfs.RangeResult{}, err
				}
			} else {
				reused.Add(1)
			}
			buf := b.Bytes()
			buf[0], buf[len(buf)-1] = byte(off/win+'0'), '\n'
			return vfs.RangeResult{Buffer: b}, nil
		}
		ctx, cancel := context.WithCancel(context.Background())
		p := &LineReadAhead{}
		cur, err := p.Read(ctx, win, 8*win, win, 0, scope, read) // 首次偏移读取，触发下一窗口预取。
		if err != nil {
			t.Fatal(err)
		}
		// 连续 4 次窗口：先 Recycle 已用完窗口（所有权移交预取器，不可再 Release），再 Read 下一窗口消费 spare。
		for i := int64(2); i <= 5; i++ {
			p.Recycle(cur.Buffer)
			next, err := p.Read(ctx, i*win, 8*win, win, 0, scope, read)
			if err != nil {
				cancel()
				p.Close()
				t.Fatalf("honor=%v 第 %d 窗口读取失败: %v", honor, i, err)
			}
			if next.Buffer.Bytes()[0] != byte(i+'0') {
				t.Fatalf("窗口 %d 内容错误", i)
			}
			cur = next
		}
		// 最后一轮回收移交 spare 后，取消上下文并触发 Read 清理在途预取，最后幂等 Close。
		p.Recycle(cur.Buffer)
		cancel()
		_, _ = p.Read(ctx, 6*win, 8*win, win, 0, scope, read)
		p.Close()
		p.Close()
		if honor && reused.Load() == 0 {
			t.Fatal("honor=true 时窗口复用未被触发")
		}
		if scope.Used() != 0 || mgr.Used() != 0 {
			t.Fatalf("honor=%v 结束后存在内存泄漏: scope=%d mgr=%d", honor, scope.Used(), mgr.Used())
		}
	}
}
