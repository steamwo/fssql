package vector

import (
	"bytes"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
)

// 测试 512KiB 字符串堆在不同预算下的保留策略，以及复用时的内容重置和关闭释放。
func TestStringVectorCacheBudget(t *testing.T) {
	for _, tc := range []struct {
		budget int64
		keep   bool
	}{{64 << 20, true}, {32 << 20, false}, {8 << 20, false}} {
		manager := memory.NewManager(tc.budget)
		scope := manager.NewScope()
		cache := NewStringVectorCache(scope, memory.NewBufferManager(nil), types.LogicalType{ID: types.Varchar})
		v, err := cache.NewFlat(256)
		if err != nil {
			t.Fatal(err)
		}
		w, err := v.NewStringBatchWriter()
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Reserve(512 << 10); err != nil {
			t.Fatal(err)
		}
		if err := w.Append(0, bytes.Repeat([]byte("x"), 4096)); err != nil {
			t.Fatal(err)
		}
		w.Commit()
		v.SetNull(1)
		data, heap := v.data, v.heap
		v.Release()

		if tc.keep != (cache.data == data && cache.heap == heap) {
			t.Fatalf("budget=%d 缓存保留结果与预期 %v 不符", tc.budget, tc.keep)
		}
		if !tc.keep && manager.Used() != 0 {
			t.Fatalf("budget=%d 拒绝缓存后仍占用 %d 字节", tc.budget, manager.Used())
		}

		reused, err := cache.NewFlat(256)
		if err != nil {
			t.Fatal(err)
		}
		if tc.keep {
			if reused.data != data || reused.heap != heap || reused.heap.used != 0 {
				t.Fatalf("budget=%d 未复用底层缓冲或堆未重置", tc.budget)
			}
			if s, ok := reused.String(0); !ok || s != "" {
				t.Fatalf("budget=%d 复用后槽位 0 残留内容 %q", tc.budget, s)
			}
		}
		if !reused.IsValid(1) {
			t.Fatalf("budget=%d 复用后槽位 1 的 NULL 位应重置为有效", tc.budget)
		}
		reused.Release()
		cache.Close()
		if manager.Used() != 0 {
			t.Fatalf("budget=%d Close 后内存未释放：%d", tc.budget, manager.Used())
		}
		if err := scope.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestStringVectorCacheTakeStorageOwnership 验证 TakeStorage 移交后原缓存立即关闭、
// 已借出向量迟到释放不污染新缓存，以及作用域或缓冲管理器不匹配时拒绝移交并归零释放。
func TestStringVectorCacheTakeStorageOwnership(t *testing.T) {
	typ := types.LogicalType{ID: types.Varchar}
	m1 := memory.NewManager(64 << 20)
	s1 := m1.NewScope()
	bm := memory.NewBufferManager(nil)

	old := NewStringVectorCache(s1, bm, typ)
	v, err := old.NewFlat(64)
	if err != nil {
		t.Fatal(err)
	}
	// 先归还一个向量进 old 缓存，使 old.data != nil。
	seed, err := old.NewFlat(64)
	if err != nil {
		t.Fatal(err)
	}
	seed.Release()
	if old.data == nil {
		t.Fatal("seed.Release 后 old 应持有缓存存储")
	}

	// 同作用域/同 bm/同类型的新缓存接管存储；v 是从 old 借出但仍在使用的迟到向量。
	cur := NewStringVectorCache(s1, bm, typ)
	cur.TakeStorage(old)
	if !old.closed || old.data != nil || cur.data == nil {
		t.Fatalf("TakeStorage 后状态异常: old.closed=%v old.data=%v cur.data=%v", old.closed, old.data != nil, cur.data != nil)
	}
	takenData := cur.data
	// 迟到向量 v 是借出中的独立存储（不是 cur.data），Release 时 old 已关闭故自行释放而不回流缓存；
	// cur 接管的存储占用（1600B）保持不变。
	usedBeforeVRelease := m1.Used()
	v.SetNull(0)
	v.Release()
	if m1.Used() >= usedBeforeVRelease || m1.Used() == 0 || cur.data != takenData {
		t.Fatalf("迟到 Release 应仅释放自身存储且保留 cur 缓存: before=%d after=%d", usedBeforeVRelease, m1.Used())
	}
	// 从 cur 借出（复用 cur.data）后 Close cur：cur.data 转给 v2 故 Close 后不为 0，v2 迟到 Release 后归零。
	v2, err := cur.NewFlat(64)
	if err != nil {
		t.Fatal(err)
	}
	if v2.data != takenData {
		t.Fatal("NewFlat 应复用 TakeStorage 接管的底层缓冲")
	}
	usedWhileV2Borrowed := m1.Used()
	cur.Close()
	if m1.Used() != usedWhileV2Borrowed {
		t.Fatalf("借出中的缓冲不应被 cur.Close 释放: %d vs %d", m1.Used(), usedWhileV2Borrowed)
	}
	v2.Release() // cur 已关闭，迟到 Release 直接释放自身缓冲
	if m1.Used() != 0 {
		t.Fatalf("cur 关闭后迟到 Release 泄漏: %d", m1.Used())
	}

	// 作用域不匹配：old2 的存储不能被不同 scope 的 cur2 接管，必须当场释放。
	m2 := memory.NewManager(64 << 20)
	s2 := m2.NewScope()
	old2 := NewStringVectorCache(s2, bm, typ)
	tmp, err := old2.NewFlat(64)
	if err != nil {
		t.Fatal(err)
	}
	tmp.Release()
	if old2.data == nil {
		t.Fatal("old2 应已缓存存储")
	}
	cur2 := NewStringVectorCache(s1, bm, typ) // 不同 scope (s1 vs s2)
	cur2.TakeStorage(old2)
	if cur2.data != nil {
		t.Fatal("不同作用域不应接管存储")
	}
	if m2.Used() != 0 {
		t.Fatalf("跨作用域拒绝接管后原作用域占用应归零: %d", m2.Used())
	}
	cur2.Close()
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
}
