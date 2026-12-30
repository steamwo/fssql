package scan

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

// TestLineReadAheadModes 表驱动覆盖正常接管、提前关闭、预算失败回退、对象变更不重试、不同 ctx、引号与低预算跳过。
func TestLineReadAheadModes(t *testing.T) {
	const win = int64(1 << 20)
	modes := []struct {
		name         string
		calls        int32 // 预期 read callback 总调用次数
		wantPrefetch bool
	}{
		{"normal", 2, true},
		{"close", 2, true},
		{"budget", 3, true},
		{"changed", 2, true},
		{"ctx", 3, true},
		{"quote", 2, false}, // 两次同步读取，首读含引号不预取
		{"low", 2, false},   // 低预算不预取，两次同步读取
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			mgr := memory.NewManager(64 << 20)
			if mode.name == "low" {
				mgr = memory.NewManager(32 << 20) // 首窗口 1MiB 占用后剩余 31MiB < 32MiB 阈值
			}
			scope, bm := mgr.NewScope(), memory.NewBufferManager(nil)
			var calls atomic.Int32
			read := func(ctx context.Context, off, n int64, _ *memory.Buffer) (vfs.RangeResult, error) {
				call := calls.Add(1)
				if err := ctx.Err(); err != nil {
					return vfs.RangeResult{}, err
				}
				if mode.name == "budget" && call == 2 { // 第 2 次（后台预取）返回预算不足
					return vfs.RangeResult{}, memory.ErrLimitExceeded
				}
				if mode.name == "changed" && call == 2 {
					return vfs.RangeResult{}, vfs.ErrObjectChanged
				}
				b, err := bm.Allocate(scope, memory.TagNetworkBuffer, int(n))
				if err != nil {
					return vfs.RangeResult{}, err
				}
				buf := b.Bytes()
				if mode.name == "quote" && call == 1 { // 仅首窗口首字节放引号，令首读跳过预取
					buf[0] = '"'
				}
				buf[len(buf)-1] = '\n'
				return vfs.RangeResult{Buffer: b}, nil
			}
			ctx := context.Background()
			p := &LineReadAhead{}
			res, err := p.Read(ctx, win, 2*win, win, '"', scope, read)
			if err != nil {
				t.Fatal(err)
			}
			res.Buffer.Release()
			if got := p.done != nil; got != mode.wantPrefetch {
				t.Fatalf("prefetched=%v want=%v", got, mode.wantPrefetch)
			}
			if mode.name == "close" {
				p.Close()
				p.Close()
				if calls.Load() != mode.calls || mgr.Used() != 0 {
					t.Fatalf("close: calls=%d want=%d used=%d", calls.Load(), mode.calls, mgr.Used())
				}
				_ = scope.Close()
				return
			}
			readCtx := ctx
			if mode.name == "ctx" {
				var cancel context.CancelFunc
				readCtx, cancel = context.WithCancel(context.Background())
				defer cancel()
			}
			res, err = p.Read(readCtx, 2*win, win, win, '"', scope, read)
			if mode.name == "changed" {
				if !errors.Is(err, vfs.ErrObjectChanged) {
					t.Fatalf("changed: expected ErrObjectChanged, got %v", err)
				}
			} else if err != nil {
				t.Fatalf("second Read err=%v", err)
			}
			if res.Buffer != nil {
				res.Buffer.Release()
			}
			p.Close()
			_ = scope.Close()
			if calls.Load() != mode.calls || mgr.Used() != 0 {
				t.Fatalf("calls=%d want=%d mgr.Used=%d", calls.Load(), mode.calls, mgr.Used())
			}
		})
	}
}
