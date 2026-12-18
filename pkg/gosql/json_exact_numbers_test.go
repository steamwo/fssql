package gosql

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestJSONGlobInferredNumericPromotionPreservesDistinctIntegers(t *testing.T) {
	for _, format := range []string{"json", "ndjson"} {
		t.Run(format, func(t *testing.T) {
			root := t.TempDir()
			for name, value := range map[string]string{"a": "9007199254740993", "b": "9007199254740992.0"} {
				txt := "{\"id\":" + value + "}"
				if format == "json" {
					txt = "[" + txt + "]"
				}
				if err := os.WriteFile(filepath.Join(root, name+"."+format), []byte(txt), 0600); err != nil {
					t.Fatal(err)
				}
			}
			u, err := FileURI(filepath.Join(root, "*."+format))
			if err != nil {
				t.Fatal(err)
			}
			db, err := OpenSQLDB(Config{LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir(), Workers: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var count int
			if err := db.QueryRowContext(context.Background(), "SELECT COUNT(DISTINCT id) FROM read_"+format+"(?)", u).Scan(&count); err != nil || count != 2 {
				t.Fatalf("distinct=%d, err=%v, want 2", count, err)
			}
			rows, err := db.Query("SELECT id FROM read_"+format+"(?) ORDER BY id", u)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			for _, want := range []string{"9007199254740992.0", "9007199254740993"} {
				if !rows.Next() {
					t.Fatalf("missing %s: %v", want, rows.Err())
				}
				var got string
				if err := rows.Scan(&got); err != nil || got != want {
					t.Fatalf("got %q err=%v, want %q", got, err, want)
				}
			}
		})
	}
}

func TestJSONInferredDoubleRejectsUnsampledInexactWholeNumber(t *testing.T) {
	ctx := context.Background()
	for _, format := range []string{"json", "ndjson"} {
		t.Run(format, func(t *testing.T) {
			root := t.TempDir()
			doc := strings.Repeat("{\"n\":1.5}\n", 2048) + "{\"n\":9007199254740993.0}\n"
			if format == "json" {
				doc = "[" + strings.ReplaceAll(strings.TrimSpace(doc), "\n", ",") + "]"
			}
			path := filepath.Join(root, "rows."+format)
			if err := os.WriteFile(path, []byte(doc), 0600); err != nil {
				t.Fatal(err)
			}
			u, err := FileURI(path)
			if err != nil {
				t.Fatal(err)
			}
			db, err := Open(Config{LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir(), Workers: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			_, err = db.QueryChunks(ctx, fmt.Sprintf("SELECT n FROM read_%s('%s')", format, u), func(c *Chunk) error { return nil })
			if err == nil || !strings.Contains(err.Error(), "cannot be represented exactly as DOUBLE") {
				t.Fatalf("wanted precision error, got %v", err)
			}
			if db.MemoryUsed() != 0 {
				t.Fatalf("managed state not released: %d", db.MemoryUsed())
			}
		})
	}
}

func TestJSONInferredDoubleOverflowPreservesNumberText(t *testing.T) {
	for _, format := range []string{"json", "ndjson"} {
		t.Run(format, func(t *testing.T) {
			root := t.TempDir()
			for name, records := range map[string][]string{
				"a": {"{\"n\":1.5,\"f\":1.25}"},
				"b": {"{\"n\":1e309,\"f\":2.5}", "{\"n\":-9.1E+400,\"f\":3.75}"},
			} {
				doc := strings.Join(records, "\n") + "\n"
				if format == "json" {
					doc = "[" + strings.Join(records, ",") + "]"
				}
				if err := os.WriteFile(filepath.Join(root, name+"."+format), []byte(doc), 0600); err != nil {
					t.Fatal(err)
				}
			}
			uri, err := FileURI(filepath.Join(root, "*."+format))
			if err != nil {
				t.Fatal(err)
			}
			db, err := OpenSQLDB(Config{LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir(), Workers: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			rows, err := db.Query("SELECT n, f FROM read_"+format+"(?) ORDER BY f", uri)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			columns, err := rows.ColumnTypes()
			if err != nil {
				t.Fatal(err)
			}
			if len(columns) != 2 || columns[0].DatabaseTypeName() != "VARCHAR" || columns[1].DatabaseTypeName() != "DOUBLE" {
				t.Fatalf("expected a VARCHAR overflow column and a DOUBLE fractional column, got %v", columns)
			}
			for i, want := range []string{"1.5", "1e309", "-9.1E+400"} {
				if !rows.Next() {
					t.Fatalf("missing number %q: %v", want, rows.Err())
				}
				var got string
				var fraction float64
				if err := rows.Scan(&got, &fraction); err != nil || got != want || fraction != 1.25*float64(i+1) {
					t.Fatalf("got %q, %v, err=%v; want %q, %v", got, fraction, err, want, 1.25*float64(i+1))
				}
			}
			if rows.Next() || rows.Err() != nil {
				t.Fatalf("expected exactly three rows: %v", rows.Err())
			}
			var n float64
			err = db.QueryRow("SELECT n FROM read_"+format+"(?, columns={'n':'DOUBLE'}) ORDER BY n", uri).Scan(&n)
			if err == nil || !strings.Contains(err.Error(), "invalid DOUBLE") {
				t.Fatalf("explicit DOUBLE must still reject overflow, got %v", err)
			}
		})
	}
}
