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

// TakeStorage 仅向新建的同类型缓存移交已归还的存储。旧缓存随即关闭，迟到的向量自行释放。
func (c *StringVectorCache) TakeStorage(old *StringVectorCache) {
	if old == nil || old == c {
		return
	}
	old.mu.Lock()
	old.closed = true
	data, heap := old.data, old.heap
	old.data, old.heap = nil, nil
	old.mu.Unlock()
	if data == nil {
		return
	}
	if c != nil && c.scope == old.scope && c.bm == old.bm && c.typ.Same(old.typ) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if !c.closed && c.data == nil {
			c.data, c.heap = data, heap
			return
		}
	}
	data.Release()
	heap.Release()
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

// put 只保留一个已归还的向量，较大的字符串堆还需受当前剩余预算约束。
func (c *StringVectorCache) put(v *Vector) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.data != nil || v.data == nil || v.heap == nil {
		return
	}
	size := int64(v.heap.buf.Len())
	if size > 1<<20 {
		return
	}
	if free := c.scope.Available(); free >= 0 && (free < 8<<20 || size > free/64) {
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
