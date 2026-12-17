package gosql

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"math/bits"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 临时 S3 Parquet 性能复测脚手架（2026-12-16）。只读取测试 env 与 manifest，不属于产品测试集。

type perfCase struct {
	Name           string `json:"name"`
	SQL            string `json:"sql"`
	Ordered        bool   `json:"ordered"`
	Digest         bool   `json:"digest"`
	CollectRows    bool   `json:"collect_rows"`
	MemoryLimit    int64  `json:"memory_limit"`
	SpillBudget    int64  `json:"spill_budget"`
	Workers        int    `json:"workers"`
	ExpectedRows   int64  `json:"expected_rows"`
	ExpectedDigest string `json:"expected_digest"`
}

type perfManifest struct {
	Endpoint string     `json:"endpoint"`
	Bucket   string     `json:"bucket"`
	Key      string     `json:"key"`
	Source   string     `json:"source"`
	Rows     int64      `json:"rows"`
	Cases    []perfCase `json:"cases"`
}

type perfResult struct {
	Name         string   `json:"name"`
	Tier         string   `json:"tier"`
	Status       string   `json:"status"`
	Error        string   `json:"error,omitempty"`
	Workers      int      `json:"workers"`
	Rows         int64    `json:"rows"`
	Seconds      float64  `json:"seconds"`
	PlanningMs   float64  `json:"planning_ms"`
	CPUSeconds   float64  `json:"cpu_seconds"`
	CPUPercent   float64  `json:"cpu_percent"`
	PeakCPU      float64  `json:"peak_cpu_percent"`
	LogicalCPUs  int      `json:"logical_cpus"`
	BaseRSS      uint64   `json:"rss_base_bytes"`
	PeakRSS      uint64   `json:"rss_peak_bytes"`
	PeakHeap     uint64   `json:"go_heap_peak_bytes"`
	Allocated    uint64   `json:"go_allocated_bytes"`
	GCCycles     uint32   `json:"gc_cycles"`
	ManagedPeak  int64    `json:"managed_peak_bytes"`
	ManagedAfter int64    `json:"managed_after_bytes"`
	MemoryLimit  int64    `json:"memory_limit_bytes"`
	SpillBudget  int64    `json:"spill_budget_bytes"`
	TempPeak     int64    `json:"temp_peak_bytes"`
	TempAfter    int64    `json:"temp_after_bytes"`
	IORequests   int64    `json:"io_requests"`
	IOBytes      int64    `json:"io_bytes"`
	RangeCalls   int64    `json:"range_requests"`
	FullGETs     int64    `json:"full_get_requests"`
	BadRanges    int64    `json:"non_206_range_responses"`
	EngineReads  int64    `json:"engine_read_requests"`
	EngineBytes  int64    `json:"engine_read_bytes"`
	FilesMatched int      `json:"files_matched"`
	FilesRead    int      `json:"files_read"`
	Chunks       int64    `json:"chunks"`
	Digest       string   `json:"digest,omitempty"`
	RowsText     []string `json:"rows_text,omitempty"`
}

func perfEnv(names []string, fallback string) string {
	for _, name := range names {
		if value := os.Getenv(name); value != "" {
			return value
		}
	}
	return fallback
}

func perfManifestPath() string {
	return perfEnv([]string{"FSSQL_PERF_MANIFEST"}, filepath.Join("..", "..", ".cache", "agent-verification", "retest-2026-12-16", "manifest.json"))
}

func perfReportPath(def string) string {
	dir := filepath.Dir(perfManifestPath())
	return perfEnv([]string{"FSSQL_PERF_REPORT"}, filepath.Join(dir, def))
}

func perfLoad(tb testing.TB) perfManifest {
	tb.Helper()
	raw, err := os.ReadFile(perfManifestPath())
	if err != nil {
		tb.Fatal(err)
	}
	var manifest perfManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		tb.Fatal(err)
	}
	if manifest.Endpoint == "" {
		manifest.Endpoint = os.Getenv("FSSQL_MINIO_ENDPOINT")
	}
	if manifest.Endpoint == "" {
		tb.Fatal("manifest endpoint missing and FSSQL_MINIO_ENDPOINT unset")
	}
	return manifest
}

func perfTier() string {
	return perfEnv([]string{"FSSQL_PERF_TIER"}, "default")
}

func perfConfig(scene perfCase) Config {
	limit := scene.MemoryLimit
	if limit == 0 {
		if value, err := strconv.ParseInt(os.Getenv("FSSQL_PERF_MEMORY"), 10, 64); err == nil && value > 0 {
			limit = value
		} else {
			limit = 64 << 20
		}
	}
	spill := scene.SpillBudget
	if spill == 0 {
		if value, err := strconv.ParseInt(os.Getenv("FSSQL_PERF_SPILL"), 10, 64); err == nil && value > 0 {
			spill = value
		} else {
			spill = 32 << 20
		}
	}
	workers := scene.Workers
	if workers == 0 {
		if value, err := strconv.Atoi(os.Getenv("FSSQL_PERF_WORKERS")); err == nil && value > 0 {
			workers = value
		} else {
			workers = 1
		}
	}
	return Config{
		MemoryLimitBytes:       limit,
		SpillMemoryBudgetBytes: spill,
		TempLimitBytes:         16 << 30,
		Workers:                workers,
		S3: &S3Config{
			Endpoint: perfEnv([]string{"FSSQL_MINIO_ENDPOINT"}, ""), Region: "us-east-1",
			ForcePathStyle: true, AllowInsecureHTTP: true,
			AccessKey:      perfEnv([]string{"FSSQL_MINIO_ACCESS_KEY"}, ""),
			SecretKey:      perfEnv([]string{"FSSQL_MINIO_SECRET_KEY"}, ""),
			RequestTimeout: 60 * time.Second,
		},
	}
}

type perfDigest struct {
	ordered   bool
	hash      hash.Hash
	sum       [4]uint64
	rows      int64
	samples   []string
	collect   bool
	limitRows int
}

func newPerfDigest(scene perfCase) *perfDigest {
	d := &perfDigest{ordered: scene.Ordered, collect: scene.CollectRows, limitRows: 120}
	if scene.Ordered {
		d.hash = sha256.New()
	}
	return d
}

func (d *perfDigest) add(row []byte) {
	if d.collect && len(d.samples) < d.limitRows {
		d.samples = append(d.samples, string(row))
	}
	d.rows++
	if d.ordered {
		_, _ = d.hash.Write(row)
		return
	}
	sum := sha256.Sum256(row)
	carry := uint64(0)
	for index := range d.sum {
		d.sum[index], carry = bits.Add64(d.sum[index], perfLeUint64(sum[index*8:]), carry)
	}
}

func perfLeUint64(raw []byte) uint64 {
	return uint64(raw[0]) | uint64(raw[1])<<8 | uint64(raw[2])<<16 | uint64(raw[3])<<24 |
		uint64(raw[4])<<32 | uint64(raw[5])<<40 | uint64(raw[6])<<48 | uint64(raw[7])<<56
}

func (d *perfDigest) text() string {
	if d.ordered {
		return fmt.Sprintf("%x", d.hash.Sum(nil))
	}
	var raw [32]byte
	for index, value := range d.sum {
		for shift := 0; shift < 8; shift++ {
			raw[index*8+shift] = byte(value >> (8 * shift))
		}
	}
	return fmt.Sprintf("%x", raw[:])
}

// QueryChunksWithStats can invoke callbacks on several workers. The scratch
// buffer, result types, sample list, row count and digest belong to one query.
func (d *perfDigest) consumer(withDigest bool) func(*Chunk) error {
	var mu sync.Mutex
	var types []Type
	var scratch [4096]byte
	return func(chunk *Chunk) error {
		mu.Lock()
		defer mu.Unlock()
		if types == nil {
			types = make([]Type, chunk.ColumnCount())
			for column := range types {
				types[column], _ = chunk.Type(column)
			}
		}
		for row := 0; row < chunk.RowCount(); row++ {
			if withDigest {
				encoded, err := perfEncodeRow(chunk, row, types, scratch[:0])
				if err != nil {
					return err
				}
				d.add(encoded)
			} else {
				d.rows++
			}
		}
		return nil
	}
}

func TestPerfDigestParallelCallbacks(t *testing.T) {
	db, err := Open(Config{Workers: 1, TempDir: t.TempDir(), ManifestDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	called := false
	_, err = db.QueryChunks(context.Background(), "SELECT CAST(42 AS BIGINT), 'same text'", func(chunk *Chunk) error {
		called = true
		for _, withDigest := range []bool{false, true} {
			scene := perfCase{CollectRows: withDigest}
			got, want := newPerfDigest(scene), newPerfDigest(scene)
			parallel, serial := got.consumer(withDigest), want.consumer(withDigest)
			var wg sync.WaitGroup
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for j := 0; j < 32; j++ {
						if err := parallel(chunk); err != nil {
							t.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
			for i := 0; i < 8*32; i++ {
				if err := serial(chunk); err != nil {
					return err
				}
			}
			if got.rows != int64(8*32*chunk.RowCount()) || got.text() != want.text() || len(got.samples) != len(want.samples) {
				t.Fatalf("digest=%v rows=%d samples=%d", withDigest, got.rows, len(got.samples))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !called {
		t.Fatal("no chunk delivered")
	}
}

func perfEncodeRow(chunk *Chunk, row int, types []Type, scratch []byte) ([]byte, error) {
	for column, logical := range types {
		null, err := chunk.IsNull(row, column)
		if err != nil {
			return nil, err
		}
		if null {
			scratch = append(scratch, 'N', ';')
			continue
		}
		switch logical.ID {
		case "VARCHAR":
			value, _, err := chunk.String(row, column)
			if err != nil {
				return nil, err
			}
			scratch = append(scratch, 'S')
			scratch = strconv.AppendInt(scratch, int64(len(value)), 10)
			scratch = append(scratch, ':')
			scratch = append(scratch, value...)
		case "BOOLEAN":
			value, _, err := chunk.Bool(row, column)
			if err != nil {
				return nil, err
			}
			scratch = append(scratch, 'B')
			if value {
				scratch = append(scratch, '1')
			} else {
				scratch = append(scratch, '0')
			}
		case "FLOAT", "DOUBLE":
			value, _, err := chunk.Float64(row, column)
			if err != nil {
				return nil, err
			}
			scratch = append(scratch, 'F')
			scratch = strconv.AppendFloat(scratch, value, 'g', 12, 64)
		case "HUGEINT":
			value, _, err := chunk.Int128(row, column)
			if err != nil {
				return nil, err
			}
			scratch = append(scratch, 'I')
			scratch = append(scratch, value.String()...)
		default:
			value, _, err := chunk.Int64(row, column)
			if err != nil {
				return nil, err
			}
			scratch = append(scratch, 'I')
			scratch = strconv.AppendInt(scratch, value, 10)
		}
		scratch = append(scratch, ';')
	}
	return append(scratch, '\n'), nil
}

func perfObserve(temp string) func() (uint64, uint64, float64, uint32, int64) {
	stop, done := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var peakRSS, peakHeap uint64
	var peakCPU float64
	var tempPeak int64
	var gcCycles uint32
	go func() {
		defer close(done)
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		_, previousCPU, _ := minIOLargeSystemMetrics()
		previousTime := time.Now()
		for {
			var heap runtime.MemStats
			runtime.ReadMemStats(&heap)
			if heap.HeapAlloc > peakHeap {
				peakHeap = heap.HeapAlloc
			}
			if heap.NumGC > gcCycles {
				gcCycles = heap.NumGC
			}
			rss, cpu, err := minIOLargeSystemMetrics()
			if err == nil && rss > peakRSS {
				peakRSS = rss
			}
			now := time.Now()
			if interval := now.Sub(previousTime).Seconds(); interval >= 0.1 {
				if usage := (cpu - previousCPU) / interval * 100; usage > peakCPU {
					peakCPU = usage
				}
				previousCPU, previousTime = cpu, now
			}
			if size := minIOLargeTempBytes(temp); size > tempPeak {
				tempPeak = size
			}
			select {
			case <-stop:
				return
			case <-ticker.C:
			}
		}
	}()
	return func() (uint64, uint64, float64, uint32, int64) {
		once.Do(func() {
			close(stop)
			<-done
		})
		return peakRSS, peakHeap, peakCPU, gcCycles, tempPeak
	}
}

func perfTimeout() time.Duration {
	if value, err := strconv.Atoi(os.Getenv("FSSQL_PERF_TIMEOUT")); err == nil && value > 0 {
		return time.Duration(value) * time.Minute
	}
	return 25 * time.Minute
}

func perfRun(tb testing.TB, manifest perfManifest, scene perfCase, meter *minIOLargeMeter, digestRun bool) perfResult {
	tb.Helper()
	config := perfConfig(scene)
	config.TempDir = tb.TempDir()
	config.ManifestDir = tb.TempDir()
	db, err := Open(config)
	if err != nil {
		tb.Fatal(err)
	}
	defer db.Close()
	debug.FreeOSMemory()
	meter.reset()
	finish := perfObserve(config.TempDir)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, cpuBefore, err := minIOLargeSystemMetrics()
	if err != nil {
		tb.Fatal(err)
	}
	result := perfResult{Name: scene.Name, Tier: perfTier(), Workers: config.Workers,
		MemoryLimit: config.MemoryLimitBytes, SpillBudget: config.SpillMemoryBudgetBytes, LogicalCPUs: runtime.NumCPU()}
	result.BaseRSS, _, _ = minIOLargeSystemMetrics()
	digest := newPerfDigest(scene)
	if !digestRun {
		digest.collect = false
	}
	consume := digest.consumer(digestRun && scene.Digest)
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), perfTimeout())
	defer cancel()
	_, stats, queryErr := db.QueryChunksWithStats(ctx, scene.SQL, consume)
	result.Seconds = time.Since(start).Seconds()
	_, cpuAfter, _ := minIOLargeSystemMetrics()
	result.CPUSeconds = cpuAfter - cpuBefore
	if result.Seconds > 0 {
		result.CPUPercent = result.CPUSeconds / result.Seconds * 100
	}
	peakRSS, peakHeap, peakCPU, gcCycles, tempPeak := finish()
	result.PeakRSS, result.PeakHeap, result.PeakCPU, result.GCCycles, result.TempPeak = peakRSS, peakHeap, peakCPU, gcCycles, tempPeak
	runtime.ReadMemStats(&after)
	result.Allocated = after.TotalAlloc - before.TotalAlloc
	result.ManagedPeak = stats.PeakManagedBytes
	result.ManagedAfter = db.MemoryUsed()
	result.TempAfter = minIOLargeTempBytes(config.TempDir)
	result.PlanningMs = float64(stats.PlanningTime.Microseconds()) / 1000.0
	result.Rows = digest.rows
	result.Chunks = stats.Chunks
	result.EngineReads = stats.ReadRequests
	result.EngineBytes = stats.BytesRead
	result.FilesMatched = stats.FilesMatched
	result.FilesRead = stats.FilesRead
	result.IORequests = meter.requests.Load()
	result.IOBytes = meter.bytes.Load()
	result.RangeCalls = meter.ranges.Load()
	result.FullGETs = meter.full.Load()
	result.BadRanges = meter.bad.Load()
	if digestRun {
		if scene.Digest {
			result.Digest = digest.text()
		}
		if scene.CollectRows {
			rows := digest.samples
			if !scene.Ordered {
				sort.Strings(rows)
			}
			result.RowsText = rows
		}
	}
	if queryErr != nil {
		result.Status = "fail"
		result.Error = queryErr.Error()
		return result
	}
	if digest.rows != stats.Rows {
		result.Status = "fail"
		result.Error = fmt.Sprintf("callback rows=%d stats rows=%d", digest.rows, stats.Rows)
		return result
	}
	if scene.ExpectedRows >= 0 && digest.rows != scene.ExpectedRows {
		result.Status = "fail"
		result.Error = fmt.Sprintf("rows=%d want=%d", digest.rows, scene.ExpectedRows)
		return result
	}
	if digestRun && scene.Digest && scene.ExpectedDigest != "" && result.Digest != scene.ExpectedDigest {
		result.Status = "fail"
		result.Error = fmt.Sprintf("digest=%s want=%s", result.Digest, scene.ExpectedDigest)
		return result
	}
	if result.ManagedAfter != 0 {
		result.Status = "fail"
		result.Error = fmt.Sprintf("managed memory leaked: %d", result.ManagedAfter)
		return result
	}
	if result.TempAfter != 0 {
		result.Status = "fail"
		result.Error = fmt.Sprintf("temp storage leaked: %d", result.TempAfter)
		return result
	}
	if result.FullGETs != 0 || result.BadRanges != 0 {
		result.Status = "fail"
		result.Error = fmt.Sprintf("unbounded reads: full_get=%d non_206=%d", result.FullGETs, result.BadRanges)
		return result
	}
	result.Status = "pass"
	return result
}

func perfSelected(name string) bool {
	filter := os.Getenv("FSSQL_PERF_CASES")
	if filter == "" {
		return true
	}
	for _, item := range strings.Split(filter, ",") {
		if strings.TrimSpace(item) == name {
			return true
		}
	}
	return false
}

func perfAppend(tb testing.TB, path string, result perfResult) {
	tb.Helper()
	raw, err := json.Marshal(result)
	if err != nil {
		tb.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	_, writeErr := file.Write(append(raw, '\n'))
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil {
		tb.Fatalf("report write=%v close=%v", writeErr, closeErr)
	}
	tb.Logf("%s", raw)
}

// perfLatency 记录每次 S3 请求的在途区间，用于区分网络等待与 CPU 计算。
type perfLatency struct {
	base        http.RoundTripper
	host        string
	mu          sync.Mutex
	items       []perfInterval
	requests    int64
	bytes       int64
	inflight    int64
	maxInflight int64
	headerNs    int64
	drainNs     int64
	slowReads   int64
	slowReadNs  int64
}

type perfInterval struct {
	start int64
	end   int64
	bytes int64
}

func (m *perfLatency) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Host != m.host {
		return m.base.RoundTrip(req)
	}
	start := time.Now().UnixNano()
	current := atomic.AddInt64(&m.inflight, 1)
	atomic.AddInt64(&m.requests, 1)
	for {
		seen := atomic.LoadInt64(&m.maxInflight)
		if seen >= current || atomic.CompareAndSwapInt64(&m.maxInflight, seen, current) {
			break
		}
	}
	resp, err := m.base.RoundTrip(req)
	if err != nil || resp.Body == nil {
		atomic.AddInt64(&m.inflight, -1)
		m.record(start, time.Now().UnixNano(), 0)
		return resp, err
	}
	atomic.AddInt64(&m.headerNs, time.Now().UnixNano()-start)
	resp.Body = &perfLatencyBody{ReadCloser: resp.Body, owner: m, start: start}
	return resp, nil
}

func (m *perfLatency) record(start, end, bytes int64) {
	m.mu.Lock()
	m.items = append(m.items, perfInterval{start: start, end: end, bytes: bytes})
	m.bytes += bytes
	m.mu.Unlock()
}

type perfLatencyBody struct {
	io.ReadCloser
	owner    *perfLatency
	start    int64
	bytes    int64
	mu       sync.Mutex
	finished bool
}

func (b *perfLatencyBody) Read(p []byte) (int, error) {
	start := time.Now()
	n, err := b.ReadCloser.Read(p)
	spent := time.Since(start).Nanoseconds()
	b.bytes += int64(n)
	atomic.AddInt64(&b.owner.drainNs, spent)
	if spent > int64(time.Millisecond) {
		atomic.AddInt64(&b.owner.slowReads, 1)
		atomic.AddInt64(&b.owner.slowReadNs, spent)
	}
	if err != nil {
		b.finish()
	}
	return n, err
}

func (b *perfLatencyBody) Close() error {
	err := b.ReadCloser.Close()
	b.finish()
	return err
}

func (b *perfLatencyBody) finish() {
	b.mu.Lock()
	if !b.finished {
		b.finished = true
		atomic.AddInt64(&b.owner.inflight, -1)
		b.owner.record(b.start, time.Now().UnixNano(), b.bytes)
	}
	b.mu.Unlock()
}

// perfUnion 合并重叠区间，得到"至少一个请求在途"的总时长。
func perfUnion(items []perfInterval) (int64, int64, int64) {
	if len(items) == 0 {
		return 0, 0, 0
	}
	sorted := append([]perfInterval(nil), items...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].start < sorted[j].start })
	var union, sum, longest int64
	cursor := sorted[0].start
	end := sorted[0].end
	for _, item := range sorted {
		span := item.end - item.start
		sum += span
		if span > longest {
			longest = span
		}
		if item.start > end {
			union += end - cursor
			cursor, end = item.start, item.end
			continue
		}
		if item.end > end {
			end = item.end
		}
	}
	union += end - cursor
	return union, sum, longest
}

func TestS3PerfProbe(t *testing.T) {
	manifest := perfLoad(t)
	name := perfEnv([]string{"FSSQL_PERF_PROBE"}, "group_by_gantry_id")
	var scene perfCase
	for _, item := range manifest.Cases {
		if item.Name == name {
			scene = item
		}
	}
	if scene.Name == "" {
		t.Fatalf("probe case %q not in manifest", name)
	}
	endpoint, err := url.Parse(os.Getenv("FSSQL_MINIO_ENDPOINT"))
	if err != nil || endpoint.Host == "" {
		t.Fatal("invalid FSSQL_MINIO_ENDPOINT")
	}
	config := perfConfig(scene)
	config.TempDir = t.TempDir()
	config.ManifestDir = t.TempDir()
	db, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	original := http.DefaultTransport
	transport := original.(*http.Transport).Clone()
	meter := &perfLatency{base: transport, host: endpoint.Host}
	http.DefaultTransport = meter
	defer func() {
		http.DefaultTransport = original
		transport.CloseIdleConnections()
	}()
	dir := filepath.Dir(perfManifestPath())
	profile, err := os.Create(filepath.Join(dir, "probe-"+name+".cpu"))
	if err != nil {
		t.Fatal(err)
	}
	if err := pprof.StartCPUProfile(profile); err != nil {
		t.Fatal(err)
	}
	debug.FreeOSMemory()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, cpuBefore, _ := minIOLargeSystemMetrics()
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), perfTimeout())
	defer cancel()
	_, stats, queryErr := db.QueryChunksWithStats(ctx, scene.SQL, func(*Chunk) error { return nil })
	rows := stats.Rows
	wall := time.Since(start)
	_, cpuAfter, _ := minIOLargeSystemMetrics()
	pprof.StopCPUProfile()
	if err := profile.Close(); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	meter.mu.Lock()
	items := append([]perfInterval(nil), meter.items...)
	meter.mu.Unlock()
	union, sum, longest := perfUnion(items)
	latencies := make([]float64, 0, len(items))
	sizes := make([]float64, 0, len(items))
	for _, item := range items {
		latencies = append(latencies, float64(item.end-item.start)/1e6)
		sizes = append(sizes, float64(item.bytes))
	}
	sort.Float64s(latencies)
	sort.Float64s(sizes)
	percentile := func(values []float64, q float64) float64 {
		if len(values) == 0 {
			return 0
		}
		index := int(float64(len(values)-1) * q)
		return values[index]
	}
	out := map[string]any{
		"case":                name,
		"status":              "pass",
		"workers":             config.Workers,
		"memory_limit_bytes":  config.MemoryLimitBytes,
		"rows":                rows,
		"wall_seconds":        wall.Seconds(),
		"process_cpu_seconds": cpuAfter - cpuBefore,
		"cpu_over_wall":       (cpuAfter - cpuBefore) / wall.Seconds(),
		"rows_per_second":     float64(rows) / wall.Seconds(),
		"requests":            meter.requests,
		"net_union_seconds":   float64(union) / 1e9,
		"net_sum_seconds":     float64(sum) / 1e9,
		"net_over_wall":       float64(union) / 1e9 / wall.Seconds(),
		"ttfb_seconds":        float64(meter.headerNs) / 1e9,
		"ttfb_over_wall":      float64(meter.headerNs) / 1e9 / wall.Seconds(),
		"drain_seconds":       float64(meter.drainNs) / 1e9,
		"slow_read_count":     meter.slowReads,
		"slow_read_seconds":   float64(meter.slowReadNs) / 1e9,
		"slow_read_over_wall": float64(meter.slowReadNs) / 1e9 / wall.Seconds(),
		"longest_ms":          float64(longest) / 1e6,
		"max_inflight":        meter.maxInflight,
		"net_bytes":           meter.bytes,
		"lat_p50_ms":          percentile(latencies, 0.5),
		"lat_p95_ms":          percentile(latencies, 0.95),
		"lat_p99_ms":          percentile(latencies, 0.99),
		"size_avg_kib":        percentile(sizes, 0.5) / 1024,
		"size_p95_kib":        percentile(sizes, 0.95) / 1024,
		"managed_peak_bytes":  stats.PeakManagedBytes,
		"temp_peak_bytes":     stats.PeakTempBytes,
		"go_alloc_bytes":      after.TotalAlloc - before.TotalAlloc,
		"gc_cycles":           after.NumGC - before.NumGC,
		"gc_pause_total_ns":   after.PauseTotalNs - before.PauseTotalNs,
		"profile":             filepath.Base(profile.Name()),
	}
	if queryErr != nil {
		out["status"] = "fail"
		out["error"] = queryErr.Error()
	}
	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "probe-"+name+".json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("%s", raw)
	if queryErr != nil {
		t.Fatal(queryErr)
	}
}

func TestS3PerfCorrectness(t *testing.T) {
	manifest := perfLoad(t)
	meter := minIOLargeInstallMeter(t)
	report := perfReportPath("correctness.jsonl")
	if err := os.WriteFile(report, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, scene := range manifest.Cases {
		if !perfSelected(scene.Name) {
			continue
		}
		scene := scene
		t.Run(scene.Name, func(t *testing.T) {
			result := perfRun(t, manifest, scene, meter, true)
			perfAppend(t, report, result)
			if result.Status != "pass" {
				t.Errorf("%s: %s", result.Name, result.Error)
			}
		})
	}
}

func BenchmarkS3Perf(b *testing.B) {
	manifest := perfLoad(b)
	meter := minIOLargeInstallMeter(b)
	samples, err := strconv.Atoi(perfEnv([]string{"FSSQL_PERF_SAMPLES"}, "3"))
	if err != nil || samples <= 0 {
		samples = 3
	}
	report := perfReportPath("bench.jsonl")
	if err := os.WriteFile(report, nil, 0o600); err != nil {
		b.Fatal(err)
	}
	for _, scene := range manifest.Cases {
		if !perfSelected(scene.Name) {
			continue
		}
		scene := scene
		b.Run(scene.Name, func(b *testing.B) {
			for iteration := 0; iteration < b.N; iteration++ {
				result := perfRun(b, manifest, scene, meter, false)
				result.Tier = fmt.Sprintf("%s#%d", perfTier(), iteration)
				perfAppend(b, report, result)
				if result.Status != "pass" {
					b.Fatalf("%s: %s", result.Name, result.Error)
				}
				b.ReportMetric(result.Seconds, "s")
				b.ReportMetric(float64(result.Rows), "rows")
				b.ReportMetric(float64(result.IOBytes), "net-B")
				b.ReportMetric(float64(result.IORequests), "net-req")
				b.ReportMetric(float64(result.ManagedPeak), "managed-peak-B")
				b.ReportMetric(float64(result.TempPeak), "temp-peak-B")
				b.ReportMetric(float64(result.PeakRSS), "rss-peak-B")
				b.ReportMetric(result.CPUSeconds, "cpu-s")
			}
		})
	}
}
