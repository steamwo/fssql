package memory

import (
	"errors"
	"testing"
)

// TestAvailableDoesNotReserve 验证可用预算反映共享占用且不制造峰值预留
func TestAvailableDoesNotReserve(t *testing.T) {
	manager := NewManager(128)
	first, second := manager.NewScope(), manager.NewScope()
	reservation, err := first.Reserve(TagVector, 32)
	if err != nil {
		t.Fatal(err)
	}
	if first.Available() != 96 || second.Available() != 96 || manager.Peak() != 32 {
		t.Fatalf("available=%d/%d peak=%d", first.Available(), second.Available(), manager.Peak())
	}
	reservation.Release()
	if second.Available() != 128 || NewManager(-1).NewScope().Available() != -1 {
		t.Fatal("available capacity did not follow release or unlimited budget")
	}
}

// TestBufferManagerResizeAllocator 验证扩容使用原分配器且失败或长度错误时回滚预算
func TestBufferManagerResizeAllocator(t *testing.T) {
	for _, wrongLength := range []bool{false, true} {
		scope := NewManager(128).NewScope()
		injected := errors.New("injected growth failure")
		manager := NewBufferManager(func(size int) ([]byte, error) {
			if size > 16 {
				if wrongLength {
					return make([]byte, size-1), nil
				}
				return nil, injected
			}
			return make([]byte, size), nil
		})
		buffer, err := manager.Allocate(scope, TagVector, 16)
		if err != nil {
			t.Fatal(err)
		}
		buffer.Bytes()[0] = 9
		err = manager.Resize(buffer, 64)
		if err == nil || (!wrongLength && !errors.Is(err, injected)) || scope.Used() != 16 || buffer.Len() != 16 || buffer.Bytes()[0] != 9 {
			t.Fatalf("err=%v used=%d len=%d first=%d", err, scope.Used(), buffer.Len(), buffer.Bytes()[0])
		}
		buffer.Release()
		if scope.Used() != 0 {
			t.Fatal("resize failure leaked managed memory")
		}
	}
}
