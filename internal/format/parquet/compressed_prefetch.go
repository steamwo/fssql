package parquet

import (
	"context"
	"errors"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

const copyReadWindow = int64(1 << 20)

type copyReadResult struct {
	buffer *memory.Buffer
	err    error
}

type copyReadFuture struct {
	at, size int64
	done     chan copyReadResult
}

// scanWindows 只在相邻行组间转交已消费的受管窗口，最多一个当前窗口和两个在途窗口。
type scanWindows []*memory.Buffer

// release 归还未被下一行组接管的全部缓冲。
func (w scanWindows) release() {
	for _, b := range w {
		b.Release()
	}
}

// compressedPrefetch 在列块范围内预取。扫描可把完整明文页所在窗口交给页面，输出向量独立持有数据。
type compressedPrefetch struct {
	ctx         context.Context
	parentDone  <-chan struct{}
	cancel      context.CancelFunc
	c           *ColumnCursor
	size        int64
	next        int64
	queue       []copyReadFuture
	active      *memory.Buffer
	at          int64
	previous    *memory.Buffer
	previousAt  int64
	multiColumn bool
	spares      scanWindows // 首批读取优先使用上组交来的窗口，末批读完后暂存可转交的窗口。
}

// startCopyPrefetch 为 COPY 新建独立预取队列，不接收扫描窗口。
func (c *ColumnCursor) startCopyPrefetch(ctx context.Context) {
	c.startPrefetch(ctx, false, nil)
}

// startPrefetch 接管上一行组的可选窗口，预算不足或长度不符时立即释放。
func (c *ColumnCursor) startPrefetch(ctx context.Context, multiColumn bool, spares scanWindows) {
	free := c.scope.Available()
	if free >= 0 {
		// 已计入作用域的窗口只会复用或释放，不重复挤占下一行组的预取预算。
		for _, spare := range spares {
			free += int64(spare.Len())
		}
	}
	size := c.prefetchSize(multiColumn, free)
	// 三块窗口已全部计费时，预算的小幅波动不必触发重新分段。只沿用原本的均分尺寸，
	// 不扩大窗口或增加并发；扣除这三块后仍须有至少 32 MiB 余量。
	if size > copyReadWindow && len(spares) == 3 && free >= 0 {
		held := int64(spares[0].Len())
		if held > size && free-3*held >= 32<<20 && held == c.prefetchSize(multiColumn, -1) {
			size = held
		}
	}
	for _, spare := range spares {
		if size <= copyReadWindow || !spare.CanReuse(c.scope, memory.TagParquetRange, int(size)) {
			spares.release()
			spares = nil
			break
		}
	}
	if size == 0 {
		return
	}
	child, cancel := context.WithCancel(ctx)
	p := &compressedPrefetch{ctx: child, parentDone: ctx.Done(), cancel: cancel, c: c, size: size, next: c.offset, multiColumn: multiColumn, spares: spares}
	c.copyPrefetch = p
	p.fill(nil)
}

// prefetchSize 按可用预算选择预取窗口，单列长扫描均分请求，避免单独读取很小的尾段。
func (c *ColumnCursor) prefetchSize(multiColumn bool, free int64) int64 {
	if c.uri.Scheme != "s3" {
		return 0
	}
	size := copyReadWindow
	remaining := c.end - c.offset
	if c.scanReadAhead && !multiColumn && remaining > 4*copyReadWindow {
		size = 2 * copyReadWindow
	}
	if free >= 0 {
		if c.scanReadAhead && free < 32*copyReadWindow {
			return 0 // keep the synchronous, reclaimable window on tight budgets
		}
		size = min(size, free/16)
		if c.scanReadAhead {
			size = min(size, free/24)
		}
	}
	if size < maxColumnReadWindow {
		return 0 // retain exact reads and existing low-budget fallback
	}
	if size > copyReadWindow {
		windows := 1 + (remaining-1)/size
		// 两路并发时优先成对读完。至少五段才合并尾段，三个新窗口总量不超过原来的四个。
		if windows >= 5 && windows%2 != 0 {
			paired := 1 + (remaining-1)/(windows-1)
			if free < 0 || paired <= free/24 {
				windows--
			}
		}
		size = 1 + (remaining-1)/windows
	}
	return size
}

// fill 单列同时预取两个窗口，多列每列一个。扫描时可覆盖已退出回看范围的等长窗口。
func (p *compressedPrefetch) fill(spare *memory.Buffer) {
	depth := 2
	if p.multiColumn || p.c.scanReadAhead && p.previous != nil {
		depth = 1
	}
	for len(p.queue) < depth && p.next < p.c.end {
		remaining := p.c.end - p.next
		size := min(p.size, remaining)
		// 均分后若最后三段还需新分配，先读稍短的一段，让末两段可复用已消费的等长窗口。
		if spare == nil && p.c.scanReadAhead && p.size > copyReadWindow &&
			remaining > 2*p.size+copyReadWindow && remaining < 3*p.size {
			size = remaining - 2*p.size
		}
		f := copyReadFuture{at: p.next, size: size, done: make(chan copyReadResult, 1)}
		p.next += f.size
		p.queue = append(p.queue, f)
		p.c.metrics.Requests++
		p.c.metrics.PlannedBytes += f.size
		var reuse *memory.Buffer
		if n := len(p.spares); spare == nil && n > 0 {
			spare = p.spares[n-1]
			p.spares[n-1] = nil
			p.spares = p.spares[:n-1]
		}
		if spare != nil {
			// 余数字节可能使某一段变短。发出新请求前先释放不匹配的旧窗口。
			if p.c.scanReadAhead && int64(spare.Len()) == f.size {
				reuse = spare
			} else {
				spare.Release()
			}
			spare = nil
		}
		go func() {
			var expected *vfs.ObjectIdentity
			if p.c.identity.Stable() {
				id := p.c.identity
				expected = &id
			}
			r, err := vfs.ReadInputRange(p.ctx, p.c.driver.ReadRange, vfs.RangeRequest{URI: p.c.uri, Offset: f.at, Length: f.size, Expected: expected, Tag: memory.TagParquetRange, Reuse: reuse}, p.c.scope, p.c.bm)
			if reuse != nil && r.Buffer != reuse {
				reuse.Release()
			}
			if err == nil && (r.Buffer == nil || int64(r.Buffer.Len()) != f.size) {
				err = vfs.ErrShortRead
			}
			if err != nil && r.Buffer != nil {
				r.Buffer.Release()
				r.Buffer = nil
			}
			f.done <- copyReadResult{buffer: r.Buffer, err: err}
		}()
	}
	if spare != nil {
		// 仅在末批且预算充足时延长已分配窗口的寿命，不为复用增加在途请求。
		if p.c.scanReadAhead && p.size > copyReadWindow && p.next == p.c.end &&
			len(p.spares) < 2 && int64(spare.Len()) == p.size {
			if free := p.c.scope.Available(); free < 0 || free >= 32<<20 {
				p.spares = append(p.spares, spare)
				return
			}
		}
		spare.Release()
	}
}

// takeScanWindows 只转交已排空的扫描队列，页体和输出向量均不借用这些窗口。
func (p *compressedPrefetch) takeScanWindows() scanWindows {
	if p == nil || !p.c.scanReadAhead || p.size <= copyReadWindow || p.next != p.c.end ||
		len(p.queue) != 0 || p.active == nil || int64(p.active.Len()) != p.size {
		return nil
	}
	windows := append(p.spares, p.active)
	p.spares, p.active = nil, nil
	return windows
}

// bytes 扫描只在跨窗口探测页头时保留回看窗口；页体按顺序复制，离开旧窗口即可复用。
func (p *compressedPrefetch) bytes(offset int64) ([]byte, error) {
	if err := p.ctx.Err(); err != nil {
		return nil, err
	}
	if p.active != nil && offset >= p.at && offset < p.at+int64(p.active.Len()) {
		return p.active.Bytes()[offset-p.at:], nil
	}
	if p.previous != nil && offset >= p.previousAt && offset < p.previousAt+int64(p.previous.Len()) {
		return p.previous.Bytes()[offset-p.previousAt:], nil
	}
	if len(p.queue) == 0 || offset != p.queue[0].at {
		return nil, errors.New("parquet: nonsequential compressed read")
	}
	f := p.queue[0]
	r := <-f.done
	p.queue = p.queue[1:]
	if r.err != nil {
		return nil, r.err
	}
	p.c.metrics.TransferredBytes += int64(r.buffer.Len())
	spare := p.previous
	headerKnown := p.c.cachedHeaderLen > 0 && p.c.cachedHeaderAt == p.c.offset
	if p.c.scanReadAhead && (headerKnown || p.c.offset == offset) {
		if spare != nil {
			spare.Release()
		}
		spare, p.previous = p.active, nil
	} else {
		// 扩大页头探测时要从页首重读；COPY 也可能借用跨界探测前的页体。
		p.previous, p.previousAt = p.active, p.at
	}
	p.active, p.at = r.buffer, f.at
	p.fill(spare)
	return p.active.Bytes(), nil
}

// read 为需要独立所有权的范围分配缓冲区，读取失败时回收。
func (p *compressedPrefetch) read(ctx context.Context, offset, length int64, tag memory.Tag) (*memory.Buffer, error) {
	out, err := p.c.bm.Allocate(p.c.scope, tag, int(length))
	if err != nil {
		return nil, err
	}
	if err := p.readInto(ctx, offset, out.Bytes()); err != nil {
		out.Release()
		return nil, err
	}
	return out, nil
}

// readInto 按顺序跨预取窗口填满目标，窗口切换后调用方仍独占目标数据。
func (p *compressedPrefetch) readInto(ctx context.Context, offset int64, dst []byte) error {
	for len(dst) > 0 {
		b, err := p.bytes(offset)
		if err != nil {
			return err
		}
		n := copy(dst, b)
		offset += int64(n)
		dst = dst[n:]
	}
	return ctx.Err()
}

// close 取消并排空全部请求，释放当前、回看和未转交的空闲窗口。
func (p *compressedPrefetch) close() {
	p.cancel()
	p.spares.release()
	p.spares = nil
	if p.active != nil {
		p.active.Release()
	}
	if p.previous != nil {
		p.previous.Release()
	}
	for _, f := range p.queue {
		r := <-f.done
		if r.buffer != nil {
			p.c.metrics.TransferredBytes += int64(r.buffer.Len())
			r.buffer.Release()
		}
	}
}

// Transfer a borrowed page's owner before dropping optional windows under
// pressure. The caller releases it after its synchronous visitor returns.
func (p *compressedPrefetch) takeOwner(offset int64) *memory.Buffer {
	if p.active != nil && offset >= p.at && offset < p.at+int64(p.active.Len()) {
		b := p.active
		p.active = nil
		return b
	}
	b := p.previous
	p.previous = nil
	return b
}
