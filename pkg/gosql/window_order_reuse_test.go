package gosql

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"sync/atomic"
	"testing"
)

func TestWindowOrderReusePreservesVolatileKeyEvaluation(t *testing.T) {
	for _, spill := range []int64{1 << 20, 1} {
		t.Run(fmt.Sprint(spill), func(t *testing.T) {
			var calls atomic.Int64
			fn := ScalarFunction{Name: "window_key_touch", Arguments: []Type{{ID: "BIGINT"}}, Result: Type{ID: "BIGINT"}, Eval: func(args []ScalarValue) (ScalarValue, error) { calls.Add(1); return args[0], nil }}
			db, err := Open(Config{ScalarFunctions: []ScalarFunction{fn}, TableFunctions: []TableFunction{groupedRowsFunction()}, Workers: 4, SpillMemoryBudgetBytes: spill, TempDir: t.TempDir(), ManifestDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for _, tc := range []struct {
				name, key, source string
				wantCalls         int64
			}{
				{"computed_key", "window_key_touch(id)", "grouped_rows()", 10},
				{"materialized_key", "k", "(SELECT id,window_key_touch(id) AS k FROM grouped_rows()) q", 5},
			} {
				t.Run(tc.name, func(t *testing.T) {
					calls.Store(0)
					sql := fmt.Sprintf(`SELECT id,SUM(id) OVER (ORDER BY %s ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),RANK() OVER (ORDER BY %s) FROM %s ORDER BY id`, tc.key, tc.key, tc.source)
					var got [][3]int64
					_, err := db.QueryChunks(context.Background(), sql, func(c *Chunk) error {
						for row := 0; row < c.RowCount(); row++ {
							id, _, err := c.Int64(row, 0)
							if err != nil {
								return err
							}
							s, ok, err := c.Int128(row, 1)
							if err != nil || !ok {
								return fmt.Errorf("sum valid=%v err=%v", ok, err)
							}
							sum, err := strconv.ParseInt(s.String(), 10, 64)
							if err != nil {
								return err
							}
							rank, _, err := c.Int64(row, 2)
							if err != nil {
								return err
							}
							got = append(got, [3]int64{id, sum, rank})
						}
						return nil
					})
					if err != nil {
						t.Fatal(err)
					}
					want := [][3]int64{{1, 1, 1}, {2, 3, 2}, {3, 6, 3}, {4, 9, 4}, {5, 12, 5}}
					if !reflect.DeepEqual(got, want) || calls.Load() != tc.wantCalls {
						t.Fatalf("rows=%v calls=%d want=%d", got, calls.Load(), tc.wantCalls)
					}
					if db.MemoryUsed() != 0 {
						t.Fatalf("managed leak=%d", db.MemoryUsed())
					}
				})
			}
		})
	}
}
