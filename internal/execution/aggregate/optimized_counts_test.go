package aggregate

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
)

func TestOptimizedFlatVarcharCountStar(t *testing.T) {
	mm, scope, bm := aggEnv(16 << 20)
	defer func() {
		if err := scope.Close(); err != nil || mm.Used() != 0 {
			t.Errorf("managed bytes=%d err=%v", mm.Used(), err)
		}
	}()
	a, err := NewHashAggregate(scope, bm, []types.LogicalType{{ID: types.Varchar}}, []int{0}, []Spec{{Kind: CountStar}}, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Release()
	type key struct {
		text  string
		valid bool
	}
	want := map[key]int64{}
	for _, tc := range []struct {
		labels []string
		null   int
	}{
		{[]string{"", "b", "b", "ignored", "B"}, 3},
		{[]string{"b", "", "ignored"}, 2},
		{[]string{"0", "1", "2", "3", "4", "5", "6", "7", "8"}, -1},
		{[]string{"b", "8", "ignored"}, 2},
	} {
		c := flatDistinctInput(t, scope, bm, tc.labels, tc.null)
		for i := 0; i < c.Cardinality; i++ {
			v, valid := c.Columns[0].String(i)
			want[key{v, valid}]++
		}
		err := a.Consume(context.Background(), c)
		c.Release()
		if err != nil {
			t.Fatal(err)
		}
	}
	seen := map[key]bool{}
	if err := a.Emit(context.Background(), func(c *vector.DataChunk) error {
		defer c.Release()
		for i := 0; i < c.Cardinality; i++ {
			v, valid := c.Columns[0].String(i)
			k := key{v, valid}
			count, ok := c.Columns[1].Int64(i)
			if seen[k] || !ok || count != want[k] {
				t.Errorf("key=%+v count=%d want=%d duplicate=%v", k, count, want[k], seen[k])
			}
			seen[k] = true
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != len(want) {
		t.Fatalf("groups=%d want=%d", len(seen), len(want))
	}
}

func runOptimizedVarcharDistinct(t testing.TB, budget int64, rows, groups int, requireRepartition bool) {
	t.Helper()
	h, cleanup := newExtAggHarness(t, 64<<20, 64<<20)
	defer cleanup()
	e, err := NewExternalAggregate(ExternalConfig{InputTypes: []types.LogicalType{{ID: types.Varchar}}, GroupColumns: []int{0}, CountOnly: true, EstimatedGroups: 8, MemoryBudget: budget, RadixBits: 1, MaxDepth: 12, SpillBlockBytes: 2048, Scope: h.scope, Buffers: h.bm, Temp: h.temp})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Release()
	want := map[string]bool{}
	for base := 0; base < rows; base += 256 {
		keys, err := vector.NewFlat(h.scope, h.bm, types.LogicalType{ID: types.Varchar}, min(256, rows-base))
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < keys.Count(); i++ {
			row := base + i
			if row%17 == 0 {
				keys.SetNull(i)
				continue
			}
			key := fmt.Sprintf("%04d-%s", row%groups, strings.Repeat("long-key", 16))
			if row%groups == 1 {
				key = ""
			} else if row%groups == 2 {
				key = "\x00"
			}
			if err := keys.SetString(i, key); err != nil {
				keys.Release()
				t.Fatal(err)
			}
			want[key] = true
		}
		c, err := vector.NewDataChunk(keys)
		if err != nil {
			keys.Release()
			t.Fatal(err)
		}
		err = e.Consume(context.Background(), c)
		c.Release()
		if err != nil {
			t.Fatal(err)
		}
	}
	calls := 0
	if err := e.Emit(context.Background(), func(c *vector.DataChunk) error {
		defer c.Release()
		calls++
		if c.Cardinality != 1 || len(c.Columns) != 1 {
			t.Fatalf("count output cardinality=%d columns=%d", c.Cardinality, len(c.Columns))
		}
		count, ok := c.Columns[0].Int64(0)
		if !ok || count != int64(len(want)) {
			t.Errorf("distinct count=%d valid=%v want=%d", count, ok, len(want))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("count outputs=%d", calls)
	}
	stats := e.Stats()
	if budget < 1<<20 && (stats.SpillPasses == 0 || stats.SpillPages == 0) {
		t.Fatalf("expected spill: %+v", stats)
	}
	if requireRepartition && stats.Repartitions == 0 {
		t.Fatalf("expected repartition: %+v", stats)
	}
	e.Release()
	if h.temp.Used() != 0 || h.temp.OwnedFiles() != 0 || h.mm.Used() != 0 {
		t.Fatalf("resources after Release: temp=%d files=%d memory=%d", h.temp.Used(), h.temp.OwnedFiles(), h.mm.Used())
	}
}

func TestOptimizedVarcharCountOnly(t *testing.T) {
	for _, budget := range []int64{16 << 20, 8 << 10} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) { runOptimizedVarcharDistinct(t, budget, 4096, 1024, budget < 1<<20) })
	}
}

func BenchmarkOptimizedFlatVarcharCountStar(b *testing.B) {
	_, scope, bm := aggEnv(16 << 20)
	defer scope.Close()
	c := flatDistinctInput(b, scope, bm, []string{"a", "b", "c", "d", "e"}, -1)
	defer c.Release()
	a, err := NewHashAggregate(scope, bm, []types.LogicalType{{ID: types.Varchar}}, []int{0}, []Spec{{Kind: CountStar}}, 8)
	if err != nil {
		b.Fatal(err)
	}
	defer a.Release()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := a.Consume(context.Background(), c); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if a.GroupCount() != 5 {
		b.Fatalf("groups=%d", a.GroupCount())
	}
}

func BenchmarkOptimizedVarcharCountOnlySpill(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		runOptimizedVarcharDistinct(b, 8<<10, 2048, 512, false)
	}
}

func TestTextDistinctHashCollision(t *testing.T) {
	_, scope, bm := aggEnv(1 << 20)
	defer scope.Close()
	a, err := NewHashAggregate(scope, bm, []types.LogicalType{{ID: types.Varchar}}, []int{0}, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Release()
	for pass := 0; pass < 2; pass++ {
		for _, key := range [][]byte{nil, {}, {0}, []byte("a"), []byte("a\x00")} {
			if err := a.insertTextKey(key, key != nil, 1); err != nil {
				t.Fatal(err)
			}
		}
	}
	if a.GroupCount() != 5 || a.CountNonNullGroups() != 4 {
		t.Fatalf("groups=%d non-null=%d", a.GroupCount(), a.CountNonNullGroups())
	}
}
