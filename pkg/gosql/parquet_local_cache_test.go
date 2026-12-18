package gosql

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestLocalParquetReplacementDoesNotReuseFooterAcrossQueries(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	db, err := Open(Config{LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir(), Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	makeFile := func(name string, value int64) string {
		t.Helper()
		p := filepath.Join(root, name)
		u, err := FileURI(p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.CopyTo(ctx, fmt.Sprintf("SELECT CAST(%d AS BIGINT) AS id", value), u, CopyOptions{Format: CopyFormatParquet}); err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := makeFile("current.parquet", 7)
	next := makeFile("next.parquet", 9)
	u, err := FileURI(p)
	if err != nil {
		t.Fatal(err)
	}
	check := func(want int64) {
		t.Helper()
		var got int64
		_, err := db.QueryChunks(ctx, "SELECT MAX(id) FROM read_parquet('"+u+"')", func(c *Chunk) error {
			v, valid, e := c.Int64(0, 0)
			if e != nil {
				return e
			}
			if !valid {
				return fmt.Errorf("unexpected NULL")
			}
			got = v
			return nil
		})
		if err != nil || got != want {
			t.Fatalf("MAX=%d, err=%v, want %d", got, err, want)
		}
	}
	before, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	check(7)
	replacement, err := os.ReadFile(next)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(replacement)) != before.Size() {
		t.Fatal("fixture replacement must be equal size")
	}
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(next, p); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(p, before.ModTime(), before.ModTime()); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(p)
	if err != nil || !before.ModTime().Equal(after.ModTime()) {
		t.Fatalf("fixture mtime changed: %v", err)
	}
	check(9)
}
