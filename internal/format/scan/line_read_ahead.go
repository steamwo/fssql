package scan

import (
	"bytes"
	"context"
	"errors"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

// LineReadAhead 由单个串行扫描任务独占，只预取同一文件下一个完整记录起点的窗口。
type LineReadAhead struct {
	offset, length int64              // 预取请求的绝对偏移和长度。
	parent         <-chan struct{}    // 发起请求时的取消信号，切换上下文后取消旧请求。
	cancel         context.CancelFunc // 提前结束扫描时取消在途读取。
	done           chan struct{}      // 关闭后结果的所有权交回扫描任务。
	result         vfs.RangeResult    // 仍计入原扫描预算的读取结果。
	err            error              // 延迟到消费该窗口时返回的读取错误。
	spare          *memory.Buffer     // 上一窗口已消费完，等待下一次等长预取覆盖。
}

// Recycle 交回已消费窗口；没有在途请求时立即归还预算。
func (p *LineReadAhead) Recycle(b *memory.Buffer) {
	if p == nil || p.done == nil || p.spare != nil || int64(b.Len()) != p.length {
		b.Release()
		return
	}
	p.spare = b
}

// WindowSize 首次读取保持原窗口，连续扫描且预算充足时扩大到 2 MiB。
func (p *LineReadAhead) WindowSize(offset, base int64, scope *memory.Scope) int64 {
	// 预取结果本身也占用预算，不能因此缩小同一请求并重复下载。
	if p != nil && p.done != nil && p.offset == offset {
		return max(base, p.length)
	}
	if p != nil && offset > 0 && base == 1<<20 {
		if free := scope.Available(); free < 0 || free >= 48<<20 {
			return 2 << 20
		}
	}
	return base
}

// Read 在解析当前窗口时并行读取下一窗口。首读不预取，以免短查询额外访问远端。
func (p *LineReadAhead) Read(ctx context.Context, offset, remaining, length int64, quote byte, scope *memory.Scope,
	read func(context.Context, int64, int64, *memory.Buffer) (vfs.RangeResult, error)) (vfs.RangeResult, error) {
	var result vfs.RangeResult
	var err error
	spare := p.spare
	p.spare = nil
	defer func() {
		if spare != nil {
			spare.Release()
		}
	}()
	if p.done != nil && p.offset == offset && p.length == length && p.parent == ctx.Done() {
		<-p.done
		p.cancel()
		result, err = p.result, p.err
		*p = LineReadAhead{}
		if err != nil || ctx.Err() != nil {
			if result.Buffer != nil {
				result.Buffer.Release()
			}
			if ctx.Err() != nil {
				return vfs.RangeResult{}, ctx.Err()
			}
			if !errors.Is(err, memory.ErrLimitExceeded) {
				return vfs.RangeResult{}, err
			}
			result = vfs.RangeResult{}
		}
	} else {
		p.Close()
	}
	if result.Buffer == nil {
		if spare != nil {
			spare.Release()
			spare = nil
		}
		result, err = read(ctx, offset, length, nil)
		if err != nil {
			return result, err
		}
	}
	if offset == 0 || (length != 1<<20 && length != 2<<20) || remaining <= length || result.Buffer == nil || int64(result.Buffer.Len()) != length {
		return result, nil
	}
	if free := scope.Available(); free >= 0 {
		if spare != nil {
			free += int64(spare.Len())
		}
		if free < 32<<20 {
			return result, nil
		}
	}
	data := result.Buffer.Bytes()
	next := int64(bytes.LastIndexByte(data, '\n') + 1)
	// CSV 引号内可能换行，孤立 CR 也会结束记录，不能从最后一个 LF 推断下次请求。
	if next == 0 || quote != 0 && (bytes.IndexByte(data, quote) >= 0 || bytes.IndexByte(data[next:], '\r') >= 0) {
		return result, nil
	}
	child, cancel := context.WithCancel(ctx)
	p.offset, p.length = offset+next, min(length, remaining-next)
	p.parent, p.cancel, p.done = ctx.Done(), cancel, make(chan struct{})
	var reuse *memory.Buffer
	if spare != nil && int64(spare.Len()) == p.length {
		reuse, spare = spare, nil
	}
	go func() {
		p.result, p.err = read(child, p.offset, p.length, reuse)
		if reuse != nil && p.result.Buffer != reuse {
			reuse.Release()
		}
		close(p.done)
	}()
	return result, nil
}

// Close 等待在途读取退出并释放未消费的窗口，可重复调用。
func (p *LineReadAhead) Close() {
	if p == nil || p.done == nil {
		return
	}
	p.cancel()
	<-p.done
	if p.spare != nil {
		p.spare.Release()
	}
	if p.result.Buffer != nil {
		p.result.Buffer.Release()
	}
	*p = LineReadAhead{}
}
