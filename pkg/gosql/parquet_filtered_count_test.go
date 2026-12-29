package gosql

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func filteredCountFixture(tb testing.TB, workers, rows int) (*DB, string) {
	tb.Helper()
	root := tb.TempDir()
	db, err := Open(Config{MemoryLimitBytes: 64 << 20, Workers: workers, LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: tb.TempDir(), ManifestDir: tb.TempDir()})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { db.Close() })
	uri, err := FileURI(filepath.Join(root, "counts.parquet"))
	if err != nil {
		tb.Fatal(err)
	}
	query := fmt.Sprintf("SELECT range AS id, CAST(range AS DOUBLE) AS amount, CASE WHEN range%%3=0 THEN NULL ELSE range END AS nullable, CASE WHEN range%%3=0 THEN 'a' WHEN range%%3=1 THEN 'm' ELSE 'z' END AS label FROM range(%d)", rows)
	result, err := db.CopyTo(context.Background(), query, uri, CopyOptions{Format: CopyFormatParquet, ParquetRowGroupRows: 2048, ParquetPageRows: 512})
	if err != nil || result.Rows != int64(rows) {
		tb.Fatalf("copy=%+v error=%v", result, err)
	}
	if used := db.MemoryUsed(); used != 0 {
		tb.Fatalf("fixture leaked %d bytes", used)
	}
	return db, " FROM read_parquet('" + strings.ReplaceAll(uri, "'", "''") + "')"
}

func checkFilteredCount(tb testing.TB, db *DB, query string, want int64) {
	tb.Helper()
	rows := 0
	_, err := db.QueryChunks(context.Background(), query, func(chunk *Chunk) error {
		for row := 0; row < chunk.RowCount(); row++ {
			got, valid, err := chunk.Int64(row, 0)
			if err != nil {
				return err
			}
			if !valid || got != want {
				return fmt.Errorf("count=%d valid=%v want=%d", got, valid, want)
			}
			rows++
		}
		return nil
	})
	if err != nil || rows != 1 {
		tb.Fatalf("%s: rows=%d error=%v", query, rows, err)
	}
	if used := db.MemoryUsed(); used != 0 {
		tb.Fatalf("%s leaked %d bytes", query, used)
	}
}

func TestParquetFilteredCount(t *testing.T) {
	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers_%d", workers), func(t *testing.T) {
			db, source := filteredCountFixture(t, workers, 8192)
			for _, tc := range []struct {
				name, aggregate, predicate string
				want                       int64
			}{
				{"threshold", "COUNT(*)", "id >= 7936", 256},
				{"double_threshold", "COUNT(*)", "amount >= 7936", 256},
				{"null", "COUNT(*)", "nullable IS NULL", 2731},
				{"not_null", "COUNT(*)", "nullable IS NOT NULL", 5461},
				{"and", "COUNT(*)", "id >= 2047 AND id < 4101 AND nullable IS NOT NULL", 1370},
				{"string_range", "COUNT(*)", "label >= 'm' AND label < 'z'", 2731},
				{"empty", "COUNT(*)", "id < 0", 0},
				{"or_fallback", "COUNT(*)", "id = 1 OR id = 4096", 2},
				{"expression_fallback", "COUNT(*)", "id + 1 >= 8190", 3},
				{"partial_and_fallback", "COUNT(*)", "id >= 4096 AND id % 2 = 0", 2048},
				{"column_count", "COUNT(nullable)", "id >= 7936", 171},
			} {
				t.Run(tc.name, func(t *testing.T) {
					checkFilteredCount(t, db, "SELECT "+tc.aggregate+source+" WHERE "+tc.predicate, tc.want)
				})
			}
		})
	}
}

func BenchmarkParquetFilteredCount(b *testing.B) {
	db, source := filteredCountFixture(b, 1, 65536)
	for _, tc := range []struct {
		name, predicate string
		want            int64
	}{
		{"threshold", "id >= 61440", 4096},
		{"and", "id >= 61440 AND nullable IS NOT NULL", 2730},
	} {
		b.Run(tc.name, func(b *testing.B) {
			query := "SELECT COUNT(*)" + source + " WHERE " + tc.predicate
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				checkFilteredCount(b, db, query, tc.want)
			}
		})
	}
}
