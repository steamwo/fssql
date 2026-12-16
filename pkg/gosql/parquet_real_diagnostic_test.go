package gosql

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestRealParquetDiagnostic 只读远程来源并测量有界结果处理
func TestRealParquetDiagnostic(t *testing.T) {
	if testing.Short() || os.Getenv("FSSQL_DIAG_REAL") != "1" {
		t.Skip("real source")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	root := t.TempDir()
	key := make([]byte, 16)
	db, err := Open(Config{Workers: 1, MemoryLimitBytes: 512 << 20, LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir(), S3: &S3Config{Endpoint: os.Getenv("FSSQL_MINIO_ENDPOINT"), Region: "us-east-1", ForcePathStyle: true, AllowInsecureHTTP: true, AccessKey: os.Getenv("FSSQL_MINIO_ACCESS_KEY"), SecretKey: os.Getenv("FSSQL_MINIO_SECRET_KEY")}, ParquetKeys: func(context.Context, string, string) ([]byte, error) { return key, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	base := " FROM read_parquet('" + strings.ReplaceAll(os.Getenv("FSSQL_DIAG_URI"), "'", "''") + "')"
	var names, types []string
	_, err = db.QueryChunks(ctx, "DESCRIBE SELECT *"+base, func(c *Chunk) error {
		for i := 0; i < c.RowCount(); i++ {
			n, _, _ := c.String(i, 0)
			typ, _, _ := c.String(i, 1)
			names = append(names, n)
			types = append(types, typ)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("columns=%d types=%v", len(names), types)
	quote := func(s string) string { return "\"" + strings.ReplaceAll(s, "\"", "\"\"") + "\"" }
	cols := make([]string, len(names))
	masked := false
	for i, n := range names {
		cols[i] = quote(n)
		if !masked && strings.Contains(types[i], "VARCHAR") {
			cols[i] = "substr(" + quote(n) + ",1,3) || '****' AS " + quote(n)
			masked = true
		}
	}
	cases := []struct {
		name, query string
		scan, enc   bool
	}{{"scan100k", "SELECT *" + base + " LIMIT 100000", true, false}, {"condition100k", "SELECT *" + base + " WHERE " + quote(names[0]) + " IS NOT NULL LIMIT 100000", true, false}, {"mask100k", "SELECT " + strings.Join(cols, ",") + base + " LIMIT 100000", true, false}, {"rewrite100k", "SELECT *" + base + " LIMIT 100000", false, false}, {"encrypt100k", "SELECT *" + base + " LIMIT 100000", false, true}}
	for i, tc := range cases {
		start := time.Now()
		var rows int64
		var size int64
		if tc.scan {
			_, err = db.QueryChunks(ctx, tc.query, func(c *Chunk) error { rows += int64(c.RowCount()); return nil })
		} else {
			uri, _ := FileURI(filepath.Join(root, fmt.Sprintf("out%d.parquet", i)))
			opts := CopyOptions{Format: CopyFormatParquet}
			if tc.enc {
				opts.Encryption = &ParquetEncryptionOptions{Algorithm: ParquetAES128GCM, KeyID: "diag"}
			}
			res, e := db.CopyTo(ctx, tc.query, uri, opts)
			err = e
			rows = res.Rows
			size = res.Bytes
		}
		t.Logf("case=%s elapsed=%s rows=%d output_bytes=%d err=%v", tc.name, time.Since(start), rows, size, err)
		if err != nil {
			t.Fatal(err)
		}
	}
}
