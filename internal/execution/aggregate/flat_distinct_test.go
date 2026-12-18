package aggregate

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
)

func flatDistinctInput(t testing.TB, scope *memory.Scope, bm *memory.BufferManager, labels []string, nullEntry int) *vector.DataChunk {
	t.Helper()
	source := dictionaryGroupChunk(t, scope, bm, labels, nullEntry, vector.DefaultVectorSize, 0, false)
	defer source.Release()
	rows := make([]int, source.Cardinality)
	for i := range rows {
		rows[i] = i
	}
	key, err := vector.CopySelection(scope, bm, source.Columns[0], rows)
	if err != nil {
		t.Fatal(err)
	}
	return &vector.DataChunk{Columns: []*vector.Vector{key}, Cardinality: source.Cardinality}
}

func TestSmallFlatDistinctPreservesNullOrderingAndFallback(t *testing.T) {
	ctx := context.Background()
	mm, scope, bm := aggEnv(8 << 20)
	defer func() {
		if err := scope.Close(); err != nil || mm.Used() != 0 {
			t.Errorf("managed leak=%d: %v", mm.Used(), err)
		}
	}()
	typ := types.LogicalType{ID: types.Varchar}
	a, err := NewHashAggregate(scope, bm, []types.LogicalType{typ}, []int{0}, nil, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Release()
	want := []string{"b", "<NULL>", "", "B", strings.Repeat("wide", 32), "a"}
	for _, tc := range []struct {
		labels  []string
		null    int
		handled bool
	}{
		{[]string{"b", "not a value", "", "B", "b"}, 1, true},
		{[]string{"B", "", "b", "ignored"}, 3, true},
		{[]string{strings.Repeat("wide", 32), "a"}, -1, false},
	} {
		chunk := flatDistinctInput(t, scope, bm, tc.labels, tc.null)
		n := a.GroupCount()
		handled, err := a.consumeSmallFlatDistinct(ctx, chunk)
		if err != nil || handled != tc.handled {
			t.Fatalf("handled=%v, err=%v, want %v", handled, err, tc.handled)
		}
		if !handled {
			if a.GroupCount() != n {
				t.Fatal("a declining probe modified groups")
			}
			if err := a.Consume(ctx, chunk); err != nil {
				t.Fatal(err)
			}
		}
		chunk.Release()
	}
	groupCount := len(want)
	many := make([]string, maxSmallDistinctKeys+1)
	for i := range many {
		many[i] = fmt.Sprint(i)
	}
	chunk := flatDistinctInput(t, scope, bm, many, -1)
	handled, err := a.consumeSmallFlatDistinct(ctx, chunk)
	if handled || err != nil || a.GroupCount() != groupCount {
		t.Fatalf("domain fallback: handled=%v count=%d err=%v", handled, a.GroupCount(), err)
	}
	if err := a.Consume(ctx, chunk); err != nil {
		t.Fatal(err)
	}
	chunk.Release()
	chunk = flatDistinctInput(t, scope, bm, []string{"b", "a"}, -1)
	handled, err = a.consumeSmallFlatDistinct(ctx, chunk)
	chunk.Release()
	if handled || err != nil || a.GroupCount() != groupCount+len(many) {
		t.Fatalf("known wide domain should skip the small-domain probe: handled=%v err=%v", handled, err)
	}
	want = append(want, many...)
	got := []string{}
	if err := a.Emit(ctx, func(output *vector.DataChunk) error {
		defer output.Release()
		for i := 0; i < output.Cardinality; i++ {
			v, valid := output.Columns[0].String(i)
			if !valid {
				v = "<NULL>"
			}
			got = append(got, v)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) || a.CountNonNullGroups() != len(want)-1 {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func BenchmarkLowCardFlatDistinct(b *testing.B) {
	for _, n := range []int{5, 1000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			ctx := context.Background()
			_, scope, bm := aggEnv(16 << 20)
			defer scope.Close()
			labels := make([]string, n)
			for i := range labels {
				labels[i] = fmt.Sprintf("label-%04d", i)
			}
			chunk := flatDistinctInput(b, scope, bm, labels, -1)
			defer chunk.Release()
			a, err := NewHashAggregate(scope, bm, []types.LogicalType{{ID: types.Varchar}}, []int{0}, nil, n)
			if err != nil {
				b.Fatal(err)
			}
			defer a.Release()
			if err := a.Consume(ctx, chunk); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := a.Consume(ctx, chunk); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if a.GroupCount() != n {
				b.Fatalf("groups=%d", a.GroupCount())
			}
		})
	}
}
