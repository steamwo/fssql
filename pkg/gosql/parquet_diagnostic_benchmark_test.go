package gosql

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// BenchmarkParquetDiagnostic 对比扫描过滤脱敏与加密写出
func BenchmarkParquetDiagnostic(b *testing.B) {
	ctx := context.Background()
	root := b.TempDir()
	key := make([]byte, 16)
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.ServeFile(w, r, filepath.Join(root, "input.parquet"))
	}))
	defer server.Close()
	db, err := Open(Config{S3: &S3Config{Endpoint: server.URL, Region: "us-east-1", ForcePathStyle: true, AllowInsecureHTTP: true, AccessKey: "test", SecretKey: "test"}, Workers: 1, MemoryLimitBytes: 512 << 20, LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: b.TempDir(), ManifestDir: b.TempDir(), ParquetKeys: func(context.Context, string, string) ([]byte, error) { return key, nil }})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	input, _ := FileURI(filepath.Join(root, "input.parquet"))
	_, err = db.CopyTo(ctx, "SELECT range AS id, '13812345678' AS phone, 'payload-' || CAST(range AS VARCHAR) AS note FROM range(1000000)", input, CopyOptions{Format: CopyFormatParquet})
	if err != nil {
		b.Fatal(err)
	}
	if os.Getenv("DIAG_REMOTE") == "1" {
		input = "s3://test/input.parquet"
	}
	base := " FROM read_parquet('" + input + "')"
	cases := []struct {
		name, sql, codec string
		scan, encrypt    bool
	}{
		{"scan", "SELECT *" + base, "", true, false},
		{"filter_scan", "SELECT *" + base + " WHERE id >= 900000", "", true, false},
		{"mask_scan", "SELECT id, substr(phone,1,3) || '****' || substr(phone,8,4) AS phone,note" + base, "", true, false},
		{"rewrite_identity", "SELECT *" + base, "identity", false, false},
		{"rewrite_snappy", "SELECT *" + base, "snappy", false, false},
		{"encrypted_fast", "SELECT *" + base, "snappy", false, true},
		{"filter_encrypted", "SELECT *" + base + " WHERE id >= 900000", "snappy", false, true},
		{"mask_encrypted", "SELECT id, substr(phone,1,3) || '****' || substr(phone,8,4) AS phone,note" + base, "snappy", false, true},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			requests.Store(0)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if tc.scan {
					_, err = db.QueryChunks(ctx, tc.sql, func(*Chunk) error { return nil })
				} else {
					output, _ := FileURI(filepath.Join(root, fmt.Sprintf("%s-%d.parquet", tc.name, i)))
					opts := CopyOptions{Format: CopyFormatParquet, Compression: tc.codec}
					if tc.encrypt {
						opts.Encryption = &ParquetEncryptionOptions{Algorithm: ParquetAES128GCM, KeyID: "diag"}
					}
					_, err = db.CopyTo(ctx, tc.sql, output, opts)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(requests.Load())/float64(b.N), "HTTP/op")
		})
	}
}
