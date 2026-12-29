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

// Column-bounded GETs overlap network I/O with page processing. Only plaintext
// COPY borrows immutable input bytes. Scans always copy into owned buffers.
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
}

func (c *ColumnCursor) startCopyPrefetch(ctx context.Context) {
	c.startPrefetch(ctx, false)
}

func (c *ColumnCursor) startPrefetch(ctx context.Context, multiColumn bool) {
	if c.uri.Scheme != "s3" {
		return
	}
	size := copyReadWindow
	if free := c.scope.Available(); free >= 0 {
		if c.scanReadAhead && free < 32*copyReadWindow {
			return // keep the synchronous, reclaimable window on tight budgets
		}
		size = min(size, free/16)
	}
	if size < maxColumnReadWindow {
		return // retain exact reads and existing low-budget fallback
	}
	child, cancel := context.WithCancel(ctx)
	p := &compressedPrefetch{ctx: child, parentDone: ctx.Done(), cancel: cancel, c: c, size: size, next: c.offset, multiColumn: multiColumn}
	c.copyPrefetch = p
	p.fill()
}

func (p *compressedPrefetch) fill() {
	depth := 2
	if p.multiColumn || (p.c.scanReadAhead && p.active != nil) {
		depth = 1 // after startup overlap only the next GET with decoding
	}
	for len(p.queue) < depth && p.next < p.c.end {
		f := copyReadFuture{at: p.next, size: min(p.size, p.c.end-p.next), done: make(chan copyReadResult, 1)}
		p.next += f.size
		p.queue = append(p.queue, f)
		p.c.metrics.Requests++
		p.c.metrics.PlannedBytes += f.size
		go func() {
			var expected *vfs.ObjectIdentity
			if p.c.identity.Stable() {
				id := p.c.identity
				expected = &id
			}
			r, err := vfs.ReadInputRange(p.ctx, p.c.driver.ReadRange, vfs.RangeRequest{URI: p.c.uri, Offset: f.at, Length: f.size, Expected: expected, Tag: memory.TagParquetRange}, p.c.scope, p.c.bm)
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
}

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
	if p.active != nil {
		if p.previous != nil {
			p.previous.Release()
		}
		p.previous, p.previousAt = p.active, p.at
		p.active = nil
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
	p.active, p.at = r.buffer, f.at
	// Preserve the preceding window for a header probe straddling a boundary.
	// At most two consumed windows plus two pending GETs remain charged.
	p.fill()
	return p.active.Bytes(), nil
}

func (p *compressedPrefetch) read(ctx context.Context, offset, length int64, tag memory.Tag) (*memory.Buffer, error) {
	out, err := p.c.bm.Allocate(p.c.scope, tag, int(length))
	if err != nil {
		return nil, err
	}
	for copied := int64(0); copied < length; {
		b, err := p.bytes(offset + copied)
		if err != nil {
			out.Release()
			return nil, err
		}
		n := copy(out.Bytes()[copied:], b[:min(int64(len(b)), length-copied)])
		copied += int64(n)
	}
	if err := ctx.Err(); err != nil {
		out.Release()
		return nil, err
	}
	return out, nil
}

func (p *compressedPrefetch) close() {
	p.cancel()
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
