package memory

import (
	"errors"
	"fmt"
)

// Available 返回共享管理器当前可用预算，负值表示未限制；最终分配仍需 Reserve
func (s *Scope) Available() int64 {
	if s == nil || s.manager == nil {
		return 0
	}
	if s.manager.Limit() < 0 {
		return -1
	}
	return max(int64(0), s.manager.Limit()-s.manager.Used())
}

// Resize 使用原 BufferManager 的分配器扩容，并保留 Buffer 的预算回滚语义
func (bm *BufferManager) Resize(buffer *Buffer, size int) error {
	if bm == nil || buffer == nil || size < 0 {
		return errors.New("memory: resize requires buffer manager, buffer and non-negative size")
	}
	allocator := bm.allocator
	if allocator == nil {
		allocator = DefaultAllocator
	}
	return buffer.Resize(size, func(n int) ([]byte, error) {
		data, err := allocator(n)
		if err != nil {
			return nil, err
		}
		if len(data) != n {
			return nil, fmt.Errorf("allocator returned %d bytes, want %d", len(data), n)
		}
		return data, nil
	})
}
