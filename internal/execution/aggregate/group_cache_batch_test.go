package aggregate

import (
	"context"
	"testing"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
)

// TestGroupCacheBatchHitAndFallback 验证跨批缓存：批1建组、批2填缓存、批3全命中（非负无NULL）、批4半命中后遇未缓存小键回退，结果精确。
func TestGroupCacheBatchHitAndFallback(t *testing.T) {
	manager, scope, buffers := aggEnv(16 << 20)
	agg, err := NewHashAggregate(scope, buffers, []types.LogicalType{{ID: types.BigInt}, {ID: types.BigInt}}, []int{0},
		[]Spec{{Kind: CountStar}, {Kind: Sum, Input: 1}, {Kind: Avg, Input: 1}}, 256)
	if err != nil {
		t.Fatal(err)
	}
	agg.groupCacheBudget = 1 << 20
	ctx := context.Background()
	counts := map[int64]int64{}
	sums := map[int64]int64{}

	feed := func(keys, vals []int64) {
		chunk := makeBigIntChunk(t, scope, buffers, keys, vals, nil)
		if err := agg.Consume(ctx, chunk); err != nil {
			chunk.Release()
			t.Fatal(err)
		}
		chunk.Release()
		for i, k := range keys {
			counts[k]++
			sums[k] += vals[i]
		}
	}
	batch := func(n int, keyFn func(int) int64) ([]int64, []int64) {
		keys, vals := make([]int64, n), make([]int64, n)
		for i := range keys {
			keys[i], vals[i] = keyFn(i), int64(i%17-8)
		}
		return keys, vals
	}

	k1, v1 := batch(1024, func(i int) int64 { return int64(i % 256) }) // 批1：建 256 个非负分组
	feed(k1, v1)
	feed(k1, v1) // 批2：填充缓存槽位

	proj := makeBigIntChunk(t, scope, buffers, k1[:16], v1[:16], nil)
	groups := make([]int, 16)
	if hit, err := agg.cachedFlatGroups(ctx, proj.Columns[0], groups); err != nil || !hit {
		t.Fatalf("expected cachedFlatGroups full hit, got hit=%v err=%v", hit, err)
	}
	proj.Release()

	k3, v3 := batch(1024, func(i int) int64 { return int64(i % 128) }) // 批3：全命中
	feed(k3, v3)
	k4, v4 := batch(1024, func(i int) int64 { return int64(i % 128) }) // 批4：前512行全命中，后半引入未缓存小键 999
	for i := 512; i < 1024; i += 2 {
		k4[i] = 999
	}
	proj4 := makeBigIntChunk(t, scope, buffers, []int64{0, 1, 999}, []int64{1, 1, 1}, nil)
	g4 := make([]int, 3)
	if hit, err := agg.cachedFlatGroups(ctx, proj4.Columns[0], g4); err != nil || hit {
		t.Fatalf("expected cachedFlatGroups miss on uncached key 999, got hit=%v err=%v", hit, err)
	}
	proj4.Release()
	feed(k4, v4)

	seen := map[int64]bool{}
	if err := agg.Emit(ctx, func(chunk *vector.DataChunk) error {
		defer chunk.Release()
		for row := 0; row < chunk.Cardinality; row++ {
			k, _ := chunk.Columns[0].Int64(row)
			c, _ := chunk.Columns[1].Int64(row)
			s, _ := chunk.Columns[2].Int128(row)
			avg, avgOK := chunk.Columns[3].Float64(row)
			if !chunk.Columns[1].IsValid(row) || !chunk.Columns[2].IsValid(row) || !avgOK ||
				c != counts[k] || s != types.Int128FromInt64(sums[k]) || avg != float64(sums[k])/float64(counts[k]) {
				t.Fatalf("key=%d got c=%d sum=%d avg=%v want c=%d sum=%d", k, c, s.Lo, avg, counts[k], sums[k])
			}
			seen[k] = true
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != len(counts) {
		t.Fatalf("emitted %d groups, want %d", len(seen), len(counts))
	}
	agg.Release()
	if err := scope.Close(); err != nil {
		t.Fatal(err)
	}
	if manager.Used() != 0 {
		t.Fatalf("managed leak=%d", manager.Used())
	}
}
