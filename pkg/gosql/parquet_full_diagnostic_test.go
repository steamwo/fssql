package gosql

import (
	"context"
	"fmt"
	"github.com/steamwo/fssql/internal/storage/vfs"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// fullRunTransport 记录来源请求耗时与实际响应字节
type fullRunTransport struct {
	next                                           http.RoundTripper
	requests, bytes, headerNS, readNS, sourceBytes atomic.Int64
}

// RoundTrip 记录请求响应头阶段并包装正文读取
func (r *fullRunTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	start := time.Now()
	res, err := r.next.RoundTrip(req)
	r.requests.Add(1)
	r.headerNS.Add(time.Since(start).Nanoseconds())
	if err == nil {
		if v := res.Header.Get("Content-Range"); v != "" {
			parts := strings.Split(v, "/")
			if n, e := strconv.ParseInt(parts[len(parts)-1], 10, 64); e == nil {
				r.sourceBytes.Store(n)
			}
		}
		res.Body = &fullRunBody{ReadCloser: res.Body, stats: r}
	}
	return res, err
}

// fullRunBody 只记录网络正文实际读取量
type fullRunBody struct {
	io.ReadCloser
	stats *fullRunTransport
}

// Read 统计正文读取时间与字节
func (b *fullRunBody) Read(p []byte) (int, error) {
	s := time.Now()
	n, e := b.ReadCloser.Read(p)
	b.stats.bytes.Add(int64(n))
	b.stats.readNS.Add(time.Since(s).Nanoseconds())
	return n, e
}

// TestRealParquetFullDiagnostic 完整导出已授权 S3 对象并清理临时产物
func TestRealParquetFullDiagnostic(t *testing.T) {
	if os.Getenv("FSSQL_DIAG_FULL") != "1" {
		t.Skip("set FSSQL_DIAG_FULL=1")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Minute)
	defer cancel()
	stats := &fullRunTransport{next: http.DefaultTransport}
	previous := http.DefaultTransport
	http.DefaultTransport = stats
	defer func() { http.DefaultTransport = previous }()
	root := t.TempDir()
	key := make([]byte, 16)
	start := time.Now()
	db, err := Open(Config{Workers: 1, MemoryLimitBytes: 512 << 20, TempLimitBytes: 32 << 30, LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: filepath.Join(root, "temp"), ManifestDir: filepath.Join(root, "manifests"), S3: &S3Config{Endpoint: os.Getenv("FSSQL_MINIO_ENDPOINT"), Region: "us-east-1", ForcePathStyle: true, AllowInsecureHTTP: true, AccessKey: os.Getenv("FSSQL_MINIO_ACCESS_KEY"), SecretKey: os.Getenv("FSSQL_MINIO_SECRET_KEY")}, ParquetKeys: func(context.Context, string, string) ([]byte, error) { return key, nil }, ParquetReadKeys: func(context.Context, string) ([]byte, error) { return key, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	t.Logf("open=%s", time.Since(start))
	source := strings.ReplaceAll(os.Getenv("FSSQL_DIAG_URI"), "'", "''")
	start = time.Now()
	for _, sql := range []string{"CREATE TEMP VIEW source AS SELECT * FROM read_parquet('" + source + "')", "CREATE TEMP VIEW S3Object AS SELECT * FROM source"} {
		if e := db.Exec(ctx, sql); e != nil {
			t.Fatal(e)
		}
	}
	t.Logf("views=%s source_bytes=%d requests=%d bytes=%d", time.Since(start), stats.sourceBytes.Load(), stats.requests.Load(), stats.bytes.Load())
	output := filepath.Join(root, "encrypted.parquet")
	uri, _ := FileURI(output)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	observe := perfObserve(root)
	defer observe()
	done := make(chan struct{})
	var managedPeak atomic.Int64
	defer close(done)
	start = time.Now()
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		lastProgress := time.Now()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				used := db.MemoryUsed()
				if used > managedPeak.Load() {
					managedPeak.Store(used)
				}
				if time.Since(lastProgress) < 15*time.Second {
					continue
				}
				lastProgress = time.Now()
				var disk int64
				_ = filepath.WalkDir(root, func(p string, d os.DirEntry, e error) error {
					if e == nil && !d.IsDir() {
						if i, e := d.Info(); e == nil {
							disk += i.Size()
						}
					}
					return nil
				})
				fmt.Printf("PROGRESS elapsed=%s requests=%d read_bytes=%d disk_bytes=%d managed_memory=%d\n", time.Since(start).Round(time.Second), stats.requests.Load(), stats.bytes.Load(), disk, db.MemoryUsed())
			}
		}
	}()
	result, err := db.CopyTo(ctx, "SELECT * FROM S3Object", uri, CopyOptions{Format: CopyFormatParquet, Encryption: &ParquetEncryptionOptions{Algorithm: ParquetAES128GCM, KeyID: "diag"}})
	elapsed := time.Since(start)
	runtime.ReadMemStats(&after)
	peakRSS, peakHeap, _, _, _ := observe()
	t.Logf("MANAGED peak_bytes=%d", managedPeak.Load())
	t.Logf("MEMORY allocated_bytes=%d gc_cycles=%d gc_pause=%s peak_rss=%d peak_heap=%d", after.TotalAlloc-before.TotalAlloc, after.NumGC-before.NumGC, time.Duration(after.PauseTotalNs-before.PauseTotalNs), peakRSS, peakHeap)
	t.Logf("FULL_COPY elapsed=%s rows=%d output_bytes=%d source_bytes=%d requests=%d read_bytes=%d headers_sum=%s body_read_sum=%s memory_after=%d err=%v", elapsed, result.Rows, result.Bytes, stats.sourceBytes.Load(), stats.requests.Load(), stats.bytes.Load(), time.Duration(stats.headerNS.Load()), time.Duration(stats.readNS.Load()), db.MemoryUsed(), err)
	if err != nil {
		t.Fatal(err)
	}
	start = time.Now()
	var rows int64
	_, err = db.QueryChunks(ctx, "SELECT count(*) FROM read_parquet('"+uri+"')", func(c *Chunk) error { n, _, e := c.Int64(0, 0); rows = n; return e })
	t.Logf("VERIFY elapsed=%s rows=%d err=%v", time.Since(start), rows, err)
	if err != nil || rows != result.Rows {
		t.Fatal("encrypted output row count mismatch", err)
	}
}

// TestRealS3RangeSizes 对比同一来源不同读取窗口的请求开销
func TestRealS3RangeSizes(t *testing.T) {
	if os.Getenv("FSSQL_DIAG_FULL") != "1" {
		t.Skip("set FSSQL_DIAG_FULL=1")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	db, err := Open(Config{MemoryLimitBytes: 512 << 20, TempDir: t.TempDir(), ManifestDir: t.TempDir(), S3: &S3Config{Endpoint: os.Getenv("FSSQL_MINIO_ENDPOINT"), Region: "us-east-1", ForcePathStyle: true, AllowInsecureHTTP: true, AccessKey: os.Getenv("FSSQL_MINIO_ACCESS_KEY"), SecretKey: os.Getenv("FSSQL_MINIO_SECRET_KEY")}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	uri, err := vfs.ParseURI(os.Getenv("FSSQL_DIAG_URI"))
	if err != nil {
		t.Fatal(err)
	}
	driver, err := db.exportRegistry.DriverFor(uri)
	if err != nil {
		t.Fatal(err)
	}
	info, err := driver.Stat(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	scope := db.memory.NewScope()
	defer scope.Close()
	for _, size := range []int64{256 << 10, 1 << 20, 4 << 20} {
		var elapsed time.Duration
		for i := 0; i < 3; i++ {
			start := time.Now()
			res, err := driver.ReadRange(ctx, vfs.RangeRequest{URI: uri, Offset: int64(i) * 64 << 20, Length: size, Expected: &info.Identity}, scope, db.buffers)
			elapsed += time.Since(start)
			if err != nil {
				t.Fatal(err)
			}
			res.Buffer.Release()
		}
		t.Logf("RANGE length=%d requests=3 total=%s avg=%s throughput_MiB_s=%.2f", size, elapsed, elapsed/3, float64(3*size)/(1<<20)/elapsed.Seconds())
	}
}
