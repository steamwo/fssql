package vector

import (
	"strings"
	"sync"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
)

func TestStringVectorCacheOwnership(t *testing.T) {
	scope := memory.NewManager(64 << 20).NewScope()
	cache := NewStringVectorCache(scope, memory.NewBufferManager(nil), types.LogicalType{ID: types.Varchar})
	newBatch := func(n int) *Vector {
		v, err := cache.NewFlat(n)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	held, returned := newBatch(256), newBatch(256)
	value := strings.Repeat("x", 32)
	if err := held.SetString(0, value); err != nil {
		t.Fatal(err)
	}
	if err := returned.SetString(0, value); err != nil {
		t.Fatal(err)
	}
	returned.SetNull(1)
	data, heap := returned.data, returned.heap
	returned.Release()
	returned.Release()
	reused := newBatch(256)
	if reused.data != data || reused.heap != heap || reused.heap.Used() != 0 || !reused.IsValid(1) {
		t.Fatal("released storage was not reset and reused")
	}
	if s, ok := reused.String(0); !ok || s != "" {
		t.Fatalf("stale value %q", s)
	}
	reused.Release()
	last := newBatch(3)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); last.Release() }()
	cache.Close()
	wg.Wait()
	if s, ok := held.String(0); !ok || s != value {
		t.Fatal("held vector corrupted")
	}
	held.Release()
	cache.Close()
	if err := scope.Close(); err != nil {
		t.Fatal(err)
	}
}
