//go:build linux

// benchmark-100m-vectors runs one independently validated local sample. The
// identical source builds against the pre-optimization and candidate commits.
package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/execution/aggregate"
	execjoin "github.com/steamwo/fssql/internal/execution/join"
	"github.com/steamwo/fssql/internal/execution/pipeline"
	execsort "github.com/steamwo/fssql/internal/execution/sort"
	"github.com/steamwo/fssql/internal/query"
	storagetemp "github.com/steamwo/fssql/internal/storage/temp"
	"github.com/steamwo/fssql/pkg/gosql"
)

const budget = int64(256 << 20)

var bigint = types.LogicalType{ID: types.BigInt}
var double = types.LogicalType{ID: types.Double}
var varchar = types.LogicalType{ID: types.Varchar}

type seed struct {
	chunks                   []*vector.DataChunk
	groups, numbers, strings []vector.DataChunk
	bestNumberID             int64
	bestNumber               float64
	bestStringID             int64
	bestString               string
}

func loadSeed(path string, rows int, scope *memory.Scope, bm *memory.BufferManager) (*seed, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	s := &seed{bestNumber: math.Inf(-1)}
	block := make([]byte, vector.DefaultVectorSize*35)
	for start := 0; start < rows; start += vector.DefaultVectorSize {
		n := min(vector.DefaultVectorSize, rows-start)
		if _, err := io.ReadFull(r, block[:n*35]); err != nil {
			return nil, err
		}
		cols := make([]*vector.Vector, 4)
		for i, typ := range []types.LogicalType{bigint, bigint, double, varchar} {
			cols[i], err = vector.NewFlat(scope, bm, typ, n)
			if err != nil {
				return nil, err
			}
		}
		ids, _, _ := cols[0].MutableFixedWidth()
		groups, _, _ := cols[1].MutableFixedWidth()
		values, _, _ := cols[2].MutableFixedWidth()
		writer, err := cols[3].NewStringBatchWriter()
		if err != nil {
			return nil, err
		}
		for row := 0; row < n; row++ {
			data := block[row*35 : (row+1)*35]
			copy(ids[row*8:row*8+8], data[:8])
			copy(groups[row*8:row*8+8], data[8:16])
			copy(values[row*8:row*8+8], data[16:24])
			if err := writer.Append(row, data[24:35]); err != nil {
				return nil, err
			}
			id := int64(binary.LittleEndian.Uint64(data[:8]))
			value := math.Float64frombits(binary.LittleEndian.Uint64(data[16:24]))
			text := string(data[24:35])
			if value > s.bestNumber || value == s.bestNumber && id < s.bestNumberID {
				s.bestNumber, s.bestNumberID = value, id
			}
			if s.bestString == "" || text < s.bestString || text == s.bestString && id < s.bestStringID {
				s.bestString, s.bestStringID = text, id
			}
		}
		writer.Commit()
		chunk := &vector.DataChunk{Columns: cols, Cardinality: n}
		s.chunks = append(s.chunks, chunk)
		s.groups = append(s.groups, vector.DataChunk{Columns: []*vector.Vector{cols[1]}, Cardinality: n})
		s.numbers = append(s.numbers, vector.DataChunk{Columns: []*vector.Vector{cols[0], cols[2]}, Cardinality: n})
		s.strings = append(s.strings, vector.DataChunk{Columns: []*vector.Vector{cols[3], cols[0]}, Cardinality: n})
	}
	return s, nil
}

func (s *seed) release() {
	for _, chunk := range s.chunks {
		chunk.Release()
	}
}

type joined interface {
	BuildSink() pipeline.Sink
	ProbeSink(pipeline.Sink) pipeline.Sink
	Close()
}

type checksumSink struct {
	rows, matched int64
	sum           float64
	inner         bool
}

func (s *checksumSink) Consume(_ context.Context, c *vector.DataChunk) error {
	s.rows += int64(c.Cardinality)
	if s.inner {
		for row := 0; row < c.Cardinality; row++ {
			v, ok := c.Columns[2].Float64(row)
			if !ok {
				return fmt.Errorf("unexpected NULL build weight")
			}
			s.sum += v
		}
	} else {
		for row := 0; row < c.Cardinality; row++ {
			if c.Columns[1].IsValid(row) {
				s.matched++
			}
		}
	}
	return nil
}
func (*checksumSink) Finalize(context.Context) error { return nil }

// The embedding automatically exposes the candidate's optional fused interface;
// this source never names new APIs, so the baseline compiles identically.
type globalSink struct{ *aggregate.HashAggregate }

func (*globalSink) Finalize(context.Context) error { return nil }

type result struct {
	Case           string  `json:"case"`
	Path           string  `json:"path"`
	Source         string  `json:"source"`
	Format         string  `json:"format,omitempty"`
	Rows           int64   `json:"rows"`
	Matched        int64   `json:"matched,omitempty"`
	Sum            float64 `json:"sum,omitempty"`
	TopID          int64   `json:"top_id,omitempty"`
	TopValue       float64 `json:"top_value,omitempty"`
	TopPayload     string  `json:"top_payload,omitempty"`
	OutputRows     int     `json:"output_rows,omitempty"`
	Seconds        float64 `json:"seconds"`
	CPUSeconds     float64 `json:"cpu_seconds"`
	Allocated      uint64  `json:"allocated_bytes"`
	GCCycles       uint32  `json:"gc_cycles"`
	GCPause        uint64  `json:"gc_pause_ns"`
	HeapBefore     uint64  `json:"heap_before_bytes"`
	HeapAfter      uint64  `json:"heap_after_bytes"`
	RSSPeak        uint64  `json:"process_max_rss_bytes"`
	RSSEnd         uint64  `json:"rss_end_bytes"`
	ManagedPeak    int64   `json:"managed_peak_bytes"`
	ManagedAfter   int64   `json:"managed_after_bytes"`
	FixtureManaged int64   `json:"fixture_managed_bytes"`
	Pruning        bool    `json:"pruning_configured"`
	GoVersion      string  `json:"go_version"`
}

func dimension(rows int, inner bool, scope *memory.Scope, bm *memory.BufferManager) (*vector.DataChunk, error) {
	key, err := vector.NewFlat(scope, bm, bigint, rows)
	if err != nil {
		return nil, err
	}
	cols := []*vector.Vector{key}
	if inner {
		value, err := vector.NewFlat(scope, bm, double, rows)
		if err != nil {
			return nil, err
		}
		cols = append(cols, value)
	}
	for i := 0; i < rows; i++ {
		key.SetInt64(i, int64(i))
		if inner {
			cols[1].SetFloat64(i, 1+float64(i)*0.5)
		}
	}
	return &vector.DataChunk{Columns: cols, Cardinality: rows}, nil
}

func runJoin(ctx context.Context, s *seed, dim *vector.DataChunk, q *query.Context, bm *memory.BufferManager, kind, path string, repeats int, out *result) error {
	typ := execjoin.Inner
	right := []types.LogicalType{bigint, double}
	if kind == "left" {
		typ = execjoin.Left
		right = []types.LogicalType{bigint}
	}
	var j joined
	var err error
	if path == "stable" {
		j, err = execjoin.NewStableExternal(execjoin.ExternalConfig{Type: typ, LeftTypes: []types.LogicalType{bigint}, RightTypes: right, LeftKeys: []int{0}, RightKeys: []int{0}, Scope: q.Memory, Buffers: bm, Temp: q.Temp, MemoryBudget: budget, LeftEstimatedBytes: 800000000, RightEstimatedBytes: 16000})
	} else {
		j, err = execjoin.New(execjoin.Config{Type: typ, LeftTypes: []types.LogicalType{bigint}, RightTypes: right, LeftKeys: []int{0}, RightKeys: []int{0}, Scope: q.Memory, Buffers: bm})
	}
	if err != nil {
		return err
	}
	defer j.Close()
	var sink pipeline.Sink
	scalar := &checksumSink{inner: kind == "inner"}
	var global *aggregate.HashAggregate
	if path == "stable" || path == "fused" {
		input := append([]types.LogicalType{bigint}, right...)
		specs := []aggregate.Spec{{Kind: aggregate.CountStar}, {Kind: aggregate.Sum, Input: 2}}
		mask := []bool{false, false, true}
		if kind == "left" {
			specs[1] = aggregate.Spec{Kind: aggregate.Count, Input: 1}
			mask = []bool{false, true}
		}
		if setter, ok := j.(interface{ SetRequiredOutputColumns([]bool) error }); ok {
			if err := setter.SetRequiredOutputColumns(mask); err != nil {
				return err
			}
			out.Pruning = true
		}
		global, err = aggregate.NewHashAggregate(q.Memory, bm, input, nil, specs, 1)
		if err != nil {
			return err
		}
		defer global.Release()
		sink = &globalSink{global}
	} else {
		sink = scalar
	}
	build := j.BuildSink()
	if err := build.Consume(ctx, dim); err != nil {
		return err
	}
	if err := build.Finalize(ctx); err != nil {
		return err
	}
	probe := j.ProbeSink(sink)
	for repeat := 0; repeat < repeats; repeat++ {
		for i := range s.groups {
			if err := probe.Consume(ctx, &s.groups[i]); err != nil {
				return err
			}
		}
	}
	if err := probe.Finalize(ctx); err != nil {
		return err
	}
	if global != nil {
		chunk, err := global.Finalize(ctx)
		if err != nil {
			return err
		}
		defer chunk.Release()
		out.Rows, _ = chunk.Columns[0].Int64(0)
		if kind == "inner" {
			out.Sum, _ = chunk.Columns[1].Float64(0)
		} else {
			out.Matched, _ = chunk.Columns[1].Int64(0)
		}
	} else {
		out.Rows, out.Matched, out.Sum = scalar.rows, scalar.matched, scalar.sum
	}
	return nil
}

func runTop(ctx context.Context, s *seed, q *query.Context, bm *memory.BufferManager, kind string, repeats int, out *result) error {
	type sorter interface {
		Consume(context.Context, *vector.DataChunk) error
		Emit(context.Context, func(*vector.DataChunk) error) error
		Release()
	}
	var op sorter
	var err error
	chunks := s.numbers
	if kind == "numeric" {
		op, err = execsort.NewPackedTopN(execsort.PackedTopNConfig{InputTypes: []types.LogicalType{bigint, double}, Keys: []execsort.Key{{Column: 1, Desc: true}, {Column: 0}}, N: 100, MemoryBudget: budget, Scope: q.Memory, Buffers: bm})
	} else {
		op, err = execsort.NewSpillableTopN(execsort.Config{InputTypes: []types.LogicalType{varchar, bigint}, Keys: []execsort.Key{{Column: 0}, {Column: 1}}, MemoryBudget: budget, Scope: q.Memory, Buffers: bm, Temp: q.Temp, SpillBlockBytes: 64 << 10}, 100)
		chunks = s.strings
	}
	if err != nil {
		return err
	}
	defer op.Release()
	for repeat := 0; repeat < repeats; repeat++ {
		for i := range chunks {
			if err := op.Consume(ctx, &chunks[i]); err != nil {
				return err
			}
		}
	}
	return op.Emit(ctx, func(c *vector.DataChunk) error {
		defer c.Release()
		for row := 0; row < c.Cardinality; row++ {
			if kind == "numeric" {
				id, _ := c.Columns[0].Int64(row)
				value, _ := c.Columns[1].Float64(row)
				if id != s.bestNumberID || value != s.bestNumber {
					return fmt.Errorf("numeric TopN mismatch: %d %v", id, value)
				}
				out.TopID, out.TopValue = id, value
			} else {
				id, _ := c.Columns[1].Int64(row)
				payload, _ := c.Columns[0].String(row)
				if id != s.bestStringID || payload != s.bestString {
					return fmt.Errorf("VARCHAR TopN mismatch: %d %q", id, payload)
				}
				out.TopID, out.TopPayload = id, payload
			}
			out.OutputRows++
		}
		return nil
	})
}

func rss() uint64 {
	data, _ := os.ReadFile("/proc/self/status")
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			v, _ := strconv.ParseUint(fields[1], 10, 64)
			return v * 1024
		}
	}
	return 0
}
func cpu(r syscall.Rusage) float64 {
	return float64(r.Utime.Sec+r.Stime.Sec) + float64(r.Utime.Usec+r.Stime.Usec)/1e6
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	fixture := flag.String("fixture", "", "shared packed seed file")
	kind := flag.String("case", "inner", "inner, left, numeric, varchar")
	path := flag.String("path", "materialized", "materialized, fused, stable")
	source := flag.String("source", "operator", "operator, local, s3")
	format := flag.String("format", "parquet", "parquet, csv, json, ndjson")
	filePattern := flag.String("file-pattern", "part-*", "file basename pattern without extension")
	sqlRows := flag.Int64("sql-rows", 100000000, "expected physical SQL rows; a multiple of 1000")
	profilePrefix := flag.String("profile-prefix", "", "optional SQL CPU/heap profile prefix")
	seedRows := flag.Int("seed-rows", 1000000, "seed rows; must be a multiple of 1000")
	repeats := flag.Int("repeat", 100, "seed repetitions; at least 100 for TopN validation")
	flag.Parse()
	runtime.GOMAXPROCS(1)
	if *seedRows <= 0 || *seedRows%1000 != 0 || *repeats < 100 {
		return fmt.Errorf("invalid fixture shape")
	}
	if *kind != "inner" && *kind != "left" && *kind != "numeric" && *kind != "varchar" {
		return fmt.Errorf("unknown case")
	}
	if *path != "materialized" && *path != "fused" && *path != "stable" {
		return fmt.Errorf("unknown path")
	}
	if *source != "operator" {
		return runSQL(*kind, *source, *format, *filePattern, *sqlRows, *profilePrefix)
	}
	fixtureManager := memory.NewManager(budget)
	fixtureScope := fixtureManager.NewScope()
	bm := memory.NewBufferManager(nil)
	s, err := loadSeed(*fixture, *seedRows, fixtureScope, bm)
	if err != nil {
		return err
	}
	defer func() { s.release(); fixtureScope.Close() }()
	dimRows := 1000
	if *kind == "left" {
		dimRows = 500
	}
	dim, err := dimension(dimRows, *kind == "inner", fixtureScope, bm)
	if err != nil {
		return err
	}
	defer dim.Release()
	dir, err := os.MkdirTemp("", "fssql-100m-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	quotas := storagetemp.NewTemporaryMemoryManager(storagetemp.Limits{Global: 1 << 30, DefaultResourceGroup: 1 << 30, DefaultQuery: 1 << 30})
	storage, err := storagetemp.NewTemporaryStorageManager(dir, quotas)
	if err != nil {
		return err
	}
	temp, err := storage.NewQueryScope("benchmark")
	if err != nil {
		return err
	}
	manager := memory.NewManager(budget)
	q := query.NewWithTemp(context.Background(), manager, temp)
	out := result{Case: *kind, Path: *path, Source: *source, GoVersion: runtime.Version(), FixtureManaged: fixtureManager.Used()}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var cb, ca syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &cb)
	start := time.Now()
	if *kind == "inner" || *kind == "left" {
		err = runJoin(q.Context(), s, dim, q, bm, *kind, *path, *repeats, &out)
	} else {
		err = runTop(q.Context(), s, q, bm, *kind, *repeats, &out)
	}
	out.Seconds = time.Since(start).Seconds()
	syscall.Getrusage(syscall.RUSAGE_SELF, &ca)
	runtime.ReadMemStats(&after)
	if err != nil {
		return err
	}
	out.CPUSeconds = cpu(ca) - cpu(cb)
	out.Allocated = after.TotalAlloc - before.TotalAlloc
	out.GCCycles = after.NumGC - before.NumGC
	out.GCPause = after.PauseTotalNs - before.PauseTotalNs
	out.HeapBefore = before.HeapAlloc
	out.HeapAfter = after.HeapAlloc
	out.RSSPeak = uint64(ca.Maxrss) * 1024
	out.RSSEnd = rss()
	out.ManagedPeak = manager.Peak()
	out.ManagedAfter = manager.Used()
	if err := q.Close(); err != nil {
		return err
	}
	logical := int64(*seedRows) * int64(*repeats)
	if *kind == "inner" {
		if out.Rows != logical || out.Sum != float64(logical)*250.75 {
			return fmt.Errorf("INNER validation failed: %+v", out)
		}
	} else if *kind == "left" {
		if out.Rows != logical || out.Matched != logical/2 {
			return fmt.Errorf("LEFT validation failed: %+v", out)
		}
	} else {
		out.Rows = logical
		if out.OutputRows != 100 {
			return fmt.Errorf("TopN row count=%d", out.OutputRows)
		}
	}
	if manager.Used() != 0 || quotas.GlobalUsed() != 0 {
		return fmt.Errorf("resource leak: managed=%d temp=%d", manager.Used(), quotas.GlobalUsed())
	}
	runtime.KeepAlive(s)
	return json.NewEncoder(os.Stdout).Encode(out)
}

func runSQL(kind, source, format, pattern string, expectedRows int64, profilePrefix string) error {
	if format != "parquet" && format != "csv" && format != "json" && format != "ndjson" {
		return fmt.Errorf("invalid format")
	}
	if expectedRows <= 0 || expectedRows%1000 != 0 {
		return fmt.Errorf("invalid SQL rows")
	}
	if kind != "inner" && kind != "left" {
		return fmt.Errorf("SQL file validation covers JOIN cases")
	}
	dir, err := os.MkdirTemp("", "fssql-100m-sql-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	cfg := gosql.Config{Workers: 1, MemoryLimitBytes: budget, SpillMemoryBudgetBytes: budget, TempLimitBytes: 1 << 30, TempDir: filepath.Join(dir, "spill"), ManifestDir: filepath.Join(dir, "manifest"), LocalFiles: &gosql.LocalFileConfig{RootDir: "/workspace/fssql-data"}}
	uri := fmt.Sprintf("file:///workspace/fssql-data/wide-100m-v1/%s/%s.%s", format, pattern, format)
	if source == "s3" {
		uri = fmt.Sprintf("s3://%s/wide-100m-v1/%s/%s.%s", os.Getenv("FSSQL_MINIO_BUCKET"), format, pattern, format)
		cfg.S3 = &gosql.S3Config{Endpoint: os.Getenv("FSSQL_MINIO_ENDPOINT"), Region: "us-east-1", ForcePathStyle: true, AllowInsecureHTTP: true, AccessKey: os.Getenv("FSSQL_MINIO_ACCESS_KEY"), SecretKey: os.Getenv("FSSQL_MINIO_SECRET_KEY"), RequestTimeout: 30 * time.Second}
	}
	db, err := gosql.OpenSQLDB(cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	options := ""
	if format == "csv" {
		columns := []string{"'id':'BIGINT'"}
		for name := 'a'; name <= 'n'; name++ {
			columns = append(columns, fmt.Sprintf("'%c':'BIGINT'", name))
		}
		columns = append(columns, "'o':'VARCHAR'")
		options = ", columns={" + strings.Join(columns, ",") + "}"
		if format == "csv" {
			options += ", header=true"
		}
	}
	reader := fmt.Sprintf("read_%s('%s'%s)", format, uri, options)
	statement := fmt.Sprintf("SELECT COUNT(*),SUM(d.weight) FROM (SELECT id%%1000 AS grp FROM %s) f JOIN (SELECT id AS grp,1.0+CAST(id AS DOUBLE)*0.5 AS weight FROM range(1000) t(id)) d ON f.grp=d.grp", reader)
	if kind == "left" {
		statement = fmt.Sprintf("SELECT COUNT(*),COUNT(d.grp) FROM (SELECT id%%1000 AS grp FROM %s) f LEFT JOIN (SELECT id AS grp FROM range(500) t(id)) d ON f.grp=d.grp", reader)
	}
	out := result{Case: kind, Path: "public-sql", Source: source, Format: format, GoVersion: runtime.Version(), ManagedPeak: -1, ManagedAfter: -1, FixtureManaged: -1}
	runtime.GC()
	if profilePrefix != "" {
		heap, err := os.Create(profilePrefix + ".before.heap")
		if err != nil {
			return err
		}
		pprof.WriteHeapProfile(heap)
		heap.Close()
		file, err := os.Create(profilePrefix + ".cpu")
		if err != nil {
			return err
		}
		if err := pprof.StartCPUProfile(file); err != nil {
			file.Close()
			return err
		}
		defer func() {
			pprof.StopCPUProfile()
			file.Close()
			runtime.GC()
			heap, err := os.Create(profilePrefix + ".after.heap")
			if err == nil {
				pprof.WriteHeapProfile(heap)
				heap.Close()
			}
		}()
	}
	var b, a runtime.MemStats
	runtime.ReadMemStats(&b)
	var cb, ca syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &cb)
	start := time.Now()
	if kind == "inner" {
		err = db.QueryRow(statement).Scan(&out.Rows, &out.Sum)
	} else {
		err = db.QueryRow(statement).Scan(&out.Rows, &out.Matched)
	}
	out.Seconds = time.Since(start).Seconds()
	syscall.Getrusage(syscall.RUSAGE_SELF, &ca)
	runtime.ReadMemStats(&a)
	if err != nil {
		return err
	}
	out.Allocated = a.TotalAlloc - b.TotalAlloc
	out.GCCycles = a.NumGC - b.NumGC
	out.GCPause = a.PauseTotalNs - b.PauseTotalNs
	out.HeapBefore = b.HeapAlloc
	out.HeapAfter = a.HeapAlloc
	out.CPUSeconds = cpu(ca) - cpu(cb)
	out.RSSPeak = uint64(ca.Maxrss) * 1024
	out.RSSEnd = rss()
	if out.Rows != expectedRows || kind == "inner" && out.Sum != float64(expectedRows)*250.75 || kind == "left" && out.Matched != expectedRows/2 {
		return fmt.Errorf("SQL validation failed: %+v", out)
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}
