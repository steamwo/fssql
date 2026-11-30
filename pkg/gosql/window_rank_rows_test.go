package gosql

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func collectWindowText(t *testing.T, db *DB, sql string) []string {
	t.Helper()
	var got []string
	_, err := db.QueryChunks(context.Background(), sql, func(c *Chunk) error {
		for row := 0; row < c.RowCount(); row++ {
			v, ok, err := c.String(row, 0)
			if err != nil {
				return err
			}
			if !ok {
				v = "NULL"
			}
			got = append(got, v)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if used := db.MemoryUsed(); used != 0 {
		t.Fatalf("window leaked %d managed bytes", used)
	}
	return got
}

func TestWindowDecimalOverflowCleanup(t *testing.T) {
	db := groupedRowsDB(t, 1)
	const rows = `WITH t AS (
		SELECT 0 AS id,CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0)) AS x
		UNION ALL SELECT 1,1 UNION ALL SELECT 2,0)
		SELECT SUM(x) OVER (ORDER BY id `
	for _, frame := range []string{
		"ROWS BETWEEN 2 PRECEDING AND CURRENT ROW",
		"ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
	} {
		_, err := db.QueryChunks(context.Background(), rows+frame+") FROM t ORDER BY id", func(*Chunk) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "decimal overflow") {
			t.Fatalf("%s: expected decimal precision overflow, got %v", frame, err)
		}
		if db.MemoryUsed() != 0 {
			t.Fatalf("failed window leaked %d bytes", db.MemoryUsed())
		}
		if got := collectWindowText(t, db, `SELECT CAST(SUM(id) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS VARCHAR) FROM range(3) t(id) ORDER BY id`); !reflect.DeepEqual(got, []string{"0", "1", "3"}) {
			t.Fatalf("window state after failure: %v", got)
		}
	}
}

func TestRankAndBoundedRowsWindows(t *testing.T) {
	const ranks = `WITH t AS (
		SELECT 1 AS id, 'a' AS grp, 10 AS score, 'x' AS tag
		UNION ALL SELECT 2, 'a', 10, 'x'
		UNION ALL SELECT 3, 'a', 20, 'x'
		UNION ALL SELECT 4, 'a', NULL, 'x'
		UNION ALL SELECT 5, 'b', 10, 'x'
		UNION ALL SELECT 6, 'b', 10, 'y'
		UNION ALL SELECT 7, 'b', NULL, 'x'
	)`
	const amounts = `WITH t AS (
		SELECT 1 AS id, 'a' AS grp, CAST(NULL AS BIGINT) AS amount
		UNION ALL SELECT 2, 'a', 10
		UNION ALL SELECT 3, 'a', -3
		UNION ALL SELECT 4, 'a', NULL
		UNION ALL SELECT 5, 'a', NULL
		UNION ALL SELECT 6, 'a', NULL
		UNION ALL SELECT 7, 'b', 4
		UNION ALL SELECT 8, 'b', 5
	)`
	for _, spill := range []int64{1 << 20, 1} {
		t.Run(fmt.Sprintf("spill_%d", spill), func(t *testing.T) {
			db, err := Open(Config{MemoryLimitBytes: 16 << 20, TempLimitBytes: 64 << 20,
				SpillMemoryBudgetBytes: spill, Workers: 4, TempDir: t.TempDir(), ManifestDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for _, tc := range []struct {
				name, spec string
				want       []int64
			}{
				{"ties_and_gaps", "PARTITION BY grp ORDER BY score", []int64{1, 1, 3, 4, 1, 1, 3}},
				{"composite", "PARTITION BY grp ORDER BY score, tag DESC", []int64{1, 1, 3, 4, 2, 1, 3}},
				{"nulls_first_desc", "PARTITION BY grp ORDER BY score DESC NULLS FIRST", []int64{3, 3, 2, 1, 2, 2, 1}},
				{"expression", "PARTITION BY grp ORDER BY -score", []int64{2, 2, 1, 4, 1, 1, 3}},
				{"no_order", "PARTITION BY grp", []int64{1, 1, 1, 1, 1, 1, 1}},
				{"empty_spec", "", []int64{1, 1, 1, 1, 1, 1, 1}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got := collectInt64Column(t, db, ranks+` SELECT RANK() OVER (`+tc.spec+`) FROM t ORDER BY id`, 0)
					if !reflect.DeepEqual(got, tc.want) {
						t.Fatalf("ranks=%v want=%v", got, tc.want)
					}
				})
			}
			for _, tc := range []struct {
				name, expr string
				want       []string
			}{
				{"sum", "SUM(amount)", []string{"NULL", "10", "7", "7", "-3", "NULL", "4", "9"}},
				{"count", "COUNT(*)", []string{"1", "2", "3", "3", "3", "3", "1", "2"}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got := collectWindowText(t, db, amounts+` SELECT CAST(`+tc.expr+` OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS VARCHAR) FROM t ORDER BY id`)
					if !reflect.DeepEqual(got, tc.want) {
						t.Fatalf("rows=%v want=%v", got, tc.want)
					}
				})
			}
			got := collectWindowText(t, db, amounts+` SELECT CAST(SUM(amount) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN 0 PRECEDING AND CURRENT ROW) AS VARCHAR) FROM t ORDER BY id`)
			if want := []string{"NULL", "10", "-3", "NULL", "NULL", "NULL", "4", "5"}; !reflect.DeepEqual(got, want) {
				t.Fatalf("zero preceding=%v want=%v", got, want)
			}
			if got := collectWindowText(t, db, `SELECT CAST(SUM(id) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS VARCHAR) FROM range(0) t(id)`); len(got) != 0 {
				t.Fatalf("empty window=%v", got)
			}
			if got := collectInt64Column(t, db, `SELECT RANK() OVER () FROM range(0) t(id)`, 0); len(got) != 0 {
				t.Fatalf("empty rank=%v", got)
			}
			got = collectWindowText(t, db, `SELECT CAST(SUM(id) OVER (ORDER BY id ROWS BETWEEN 1000000000 PRECEDING AND CURRENT ROW) AS VARCHAR) FROM range(3) t(id) ORDER BY id`)
			if want := []string{"0", "1", "3"}; !reflect.DeepEqual(got, want) {
				t.Fatalf("large frame with small input=%v want=%v", got, want)
			}
		})
	}
}

func TestBoundedRowsSumNumericTypes(t *testing.T) {
	db := groupedRowsDB(t, 1<<20)
	for _, tc := range []struct {
		typ, value string
		want       []string
	}{
		{"BIGINT", "9223372036854775807", []string{"9223372036854775807", "18446744073709551614", "18446744073709551614"}},
		{"UBIGINT", "18446744073709551615", []string{"18446744073709551615", "36893488147419103230", "36893488147419103230"}},
		{"HUGEINT", "9223372036854775808", []string{"9223372036854775808", "18446744073709551616", "18446744073709551616"}},
		{"DECIMAL(10,2)", "123.45", []string{"123.45", "246.90", "246.90"}},
		{"DECIMAL(30,2)", "12345678901234567890.12", []string{"12345678901234567890.12", "24691357802469135780.24", "24691357802469135780.24"}},
		{"FLOAT", "1.25", []string{"1.25", "2.5", "2.5"}},
		{"DOUBLE", "1.25", []string{"1.25", "2.5", "2.5"}},
	} {
		t.Run(tc.typ, func(t *testing.T) {
			query := fmt.Sprintf(`SELECT CAST(SUM(CAST('%s' AS %s)) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS VARCHAR) FROM range(3) t(id) ORDER BY id`, tc.value, tc.typ)
			if got := collectWindowText(t, db, query); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("sum=%v want=%v", got, tc.want)
			}
		})
	}
}

func TestRankAndRowsAcrossBatches(t *testing.T) {
	db := groupedRowsDB(t, 1<<20)
	const query = `SELECT id,
		RANK() OVER (PARTITION BY grp ORDER BY peer),
		CAST(SUM(amount) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN 128 PRECEDING AND CURRENT ROW) AS VARCHAR),
		COUNT(*) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
		FROM (SELECT id, CAST(floor(id / 2500.0) AS BIGINT) AS grp,
		CAST(floor(id / 3.0) AS BIGINT) AS peer, id % 17 AS amount FROM range(5000) t(id)) q ORDER BY id`
	rows := 0
	_, err := db.QueryChunks(context.Background(), query, func(c *Chunk) error {
		for row := 0; row < c.RowCount(); row++ {
			id, _, err := c.Int64(row, 0)
			if err != nil {
				return err
			}
			start := id / 2500 * 2500
			wantRank := max(start, id/3*3) - start + 1
			rank, _, err := c.Int64(row, 1)
			if err != nil || rank != wantRank {
				return fmt.Errorf("id=%d rank=%d want=%d err=%v", id, rank, wantRank, err)
			}
			var wantSum int64
			for i := max(start, id-128); i <= id; i++ {
				wantSum += i % 17
			}
			sum, ok, err := c.String(row, 2)
			if err != nil || !ok || sum != strconv.FormatInt(wantSum, 10) {
				return fmt.Errorf("id=%d sum=%s want=%d err=%v", id, sum, wantSum, err)
			}
			count, _, err := c.Int64(row, 3)
			if err != nil || count != min(id-start+1, 3) {
				return fmt.Errorf("id=%d count=%d err=%v", id, count, err)
			}
			rows++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if rows != 5000 || db.MemoryUsed() != 0 {
		t.Fatalf("rows=%d memory=%d", rows, db.MemoryUsed())
	}
}
