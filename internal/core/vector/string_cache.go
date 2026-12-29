package vector

import (
	"sync"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
)

// StringVectorCache holds at most one released vector's storage for a single
// scan column. The buffers remain charged until reused or closed. Downstream
// consumers may release a batch concurrently, even after the scan closes.
type StringVectorCache struct {
	mu     sync.Mutex
	closed bool
	scope  *memory.Scope
	bm     *memory.BufferManager
	typ    types.LogicalType
	data   *memory.Buffer
	heap   *StringHeap
}

func NewStringVectorCache(scope *memory.Scope, bm *memory.BufferManager, typ types.LogicalType) *StringVectorCache {
	return &StringVectorCache{scope: scope, bm: bm, typ: typ}
}

func (c *StringVectorCache) NewFlat(count int) (*Vector, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.data != nil {
		if count > 0 && count <= DefaultVectorSize && c.data.Len() == 24*count {
			v := &Vector{scope: c.scope, bm: c.bm, Type: c.typ, Kind: Flat, count: count,
				validity: NewValidityMask(count), data: c.data, heap: c.heap, reuse: c}
			c.data, c.heap = nil, nil
			clear(v.data.Bytes())
			v.heap.used = 0
			return v, nil
		}
		c.drop()
	}
	v, err := NewFlat(c.scope, c.bm, c.typ, count)
	if err == nil && !c.closed && c.typ.ID == types.Varchar && count > 0 && count <= DefaultVectorSize {
		v.reuse = c
	}
	return v, err
}

func (c *StringVectorCache) put(v *Vector) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.data != nil || v.data == nil || v.heap == nil || v.heap.buf.Len() > 64<<10 {
		return
	}
	if free := c.scope.Available(); free >= 0 && free < 8<<20 {
		return
	}
	c.data, c.heap = v.data, v.heap
	v.data, v.heap = nil, nil
}

func (c *StringVectorCache) drop() {
	if c.data != nil {
		c.data.Release()
		c.heap.Release()
		c.data, c.heap = nil, nil
	}
}

func (c *StringVectorCache) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.drop()
}
