package json

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/format/scan"
	"github.com/steamwo/fssql/internal/introspection"
	"github.com/steamwo/fssql/internal/storage/fileset"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

const defaultNDJSONRangeBytes int64 = 4 << 20
const defaultNDJSONSerialRangeBytes int64 = 1 << 20

func FrameNDJSON(input []byte, final bool, maxRecords int) (records [][]byte, consumed int, err error) {
	return frameNDJSONInto(nil, input, final, maxRecords)
}

func frameNDJSONInto(records [][]byte, input []byte, final bool, maxRecords int) ([][]byte, int, error) {
	consumed := 0
	if maxRecords <= 0 {
		maxRecords = vector.DefaultVectorSize
	}
	start := 0
	for start < len(input) {
		relative := bytes.IndexByte(input[start:], '\n')
		if relative < 0 {
			break
		}
		i := start + relative
		line := bytes.TrimSpace(input[start:i])
		consumed = i + 1
		start = i + 1
		if len(line) == 0 {
			continue
		}
		records = append(records, line)
		if len(records) == maxRecords {
			return records, consumed, nil
		}
	}
	if final && start < len(input) && len(records) < maxRecords {
		line := bytes.TrimSpace(input[start:])
		consumed = len(input)
		if len(line) > 0 {
			records = append(records, line)
		}
	}
	return records, consumed, nil
}
func FirstNDJSONBoundary(input []byte) (int, bool) {
	if i := bytes.IndexByte(input, '\n'); i >= 0 {
		return i + 1, true
	}
	return 0, false
}

type NDJSONBindOptions struct {
	FileSet                     fileset.PlanOptions
	SampleBytes, MaxSampleBytes int64
	MaxRows                     int
}
type NDJSONBinding struct {
	scanSet      *fileset.ScanSet
	schema       InferredSchema
	schemaFiles  int
	explicit     bool
	strictSchema bool
}

func (b NDJSONBinding) ScanSet() *fileset.ScanSet { return b.scanSet }
func (b NDJSONBinding) Schema() InferredSchema {
	return InferredSchema{Fields: cloneJSONFields(b.schema.Fields), SampleRows: b.schema.SampleRows}
}
func (b NDJSONBinding) MatchedFiles() int {
	if b.scanSet == nil {
		return 0
	}
	return b.scanSet.MatchedFiles()
}
func (b NDJSONBinding) Fingerprint() string {
	if b.scanSet == nil {
		return ""
	}
	return b.scanSet.Fingerprint()
}

type NDJSONBinder struct {
	statementSamples fileset.StatementSampleMemo[textSourceSample]
	registry         *vfs.Registry
	planner          *fileset.Planner
	scope            *memory.Scope
	bm               *memory.BufferManager
}

func NewNDJSONBinder(r *vfs.Registry, s *memory.Scope, bm *memory.BufferManager) (*NDJSONBinder, error) {
	if r == nil || s == nil || bm == nil {
		return nil, errors.New("json: NDJSON binder requires registry, memory scope, and buffer manager")
	}
	return &NDJSONBinder{registry: r, planner: fileset.NewPlanner(r), scope: s, bm: bm}, nil
}

// BindStatement reuses an immutable sample only in the statement that
// owns this binder and only after planning the same file set again.
func (b *NDJSONBinder) BindStatement(ctx context.Context, pattern string) (NDJSONBinding, error) {
	return b.bind(ctx, pattern, NDJSONBindOptions{}, true)
}

func (b *NDJSONBinder) Bind(ctx context.Context, pattern string, opts NDJSONBindOptions) (NDJSONBinding, error) {
	return b.bind(ctx, pattern, opts, false)
}

func (b *NDJSONBinder) bind(ctx context.Context, pattern string, opts NDJSONBindOptions, statement bool) (NDJSONBinding, error) {
	source := pattern
	pattern, fileOpts, declared, err := fileOptions(pattern, opts.FileSet, b.registry)
	if err != nil {
		return NDJSONBinding{}, err
	}
	scanSet, err := b.planner.Plan(ctx, pattern, fileOpts)
	if err != nil {
		return NDJSONBinding{}, err
	}
	if len(declared.columns) != 0 {
		return NDJSONBinding{scanSet: scanSet, schema: InferredSchema{Fields: declared.columns}, explicit: true, strictSchema: declared.strict}, nil
	}
	if statement {
		if sample, ok := b.statementSamples.Lookup(source, scanSet.Fingerprint()); ok {
			return NDJSONBinding{scanSet: scanSet, schema: sample.schema, schemaFiles: sample.files}, nil
		}
	}
	schema, schemaFiles, err := inferFileSetRecords(ctx, b.registry, scanSet.Files(), b.scope, b.bm, sourceSampleOptions{
		bytes: opts.SampleBytes, maxBytes: opts.MaxSampleBytes, rows: opts.MaxRows, frame: frameNDJSONSample,
	})
	if err != nil {
		return NDJSONBinding{}, err
	}
	if statement {
		b.statementSamples.Remember(source, scanSet.Fingerprint(), textSourceSample{schema: schema, files: schemaFiles})
	}
	return NDJSONBinding{scanSet: scanSet, schema: schema, schemaFiles: schemaFiles}, nil
}
func (b *NDJSONBinder) InspectSource(ctx context.Context, pattern string, opts NDJSONBindOptions) (introspection.SourceReport, error) {
	binding, err := b.Bind(ctx, pattern, opts)
	if err != nil {
		return introspection.SourceReport{}, err
	}
	if binding.explicit {
		return introspection.NewSourceReport(binding.Schema().Fields, introspection.SchemaSourceExplicit, introspection.ConfidenceExact, binding.MatchedFiles(), 0, binding.Fingerprint(), false, false), nil
	}
	return introspection.NewSourceReport(binding.Schema().Fields, introspection.SchemaSourceSampleInferred, introspection.ConfidenceSampled, binding.MatchedFiles(), binding.schemaFiles, binding.Fingerprint(), false, false), nil
}

type NDJSONScanOptions struct {
	EnableParallel   bool
	TargetRangeBytes int64
	Projection       ProjectedPathSet
	CountOnly        bool // Internal COUNT(*) source: validate records without payload vectors.
}

// ndjsonJob 持有连续记录的窗口，后续任务接管尚未消费的数据和预取结果。
type ndjsonJob struct {
	file           fileset.FileSnapshot
	offset, length int64
	serial         bool
	window         *memory.Buffer // Owned by the claimed job or its queued continuation, never both.
	start          int
	decoder        *recordBatchDecoder
	ahead          *scan.LineReadAhead // 由本文件的串行任务独占。
}
type NDJSONSource struct {
	registry         *vfs.Registry
	binding          NDJSONBinding
	scope            *memory.Scope
	bm               *memory.BufferManager
	projection       ProjectedPathSet
	countOnly        bool
	serialRangeBytes int64
	mu               sync.Mutex
	jobs             []ndjsonJob
	remainders       []ndjsonJob // LIFO continuation jobs, separate from unclaimed files.
	failed           error
	closed           bool
	serialMu         sync.Mutex
}

func NewNDJSONSource(ctx context.Context, r *vfs.Registry, b NDJSONBinding, opts NDJSONScanOptions, scope *memory.Scope, bm *memory.BufferManager) (*NDJSONSource, error) {
	if r == nil || b.scanSet == nil || scope == nil || bm == nil {
		return nil, errors.New("json: invalid NDJSON source setup")
	}
	target := opts.TargetRangeBytes
	if target <= 0 {
		target = defaultNDJSONRangeBytes
	}
	serialTarget := target
	if serialTarget > defaultNDJSONSerialRangeBytes {
		serialTarget = defaultNDJSONSerialRangeBytes
	}
	s := &NDJSONSource{registry: r, binding: b, scope: scope, bm: bm, projection: opts.Projection, countOnly: opts.CountOnly, serialRangeBytes: serialTarget}
	for _, f := range b.scanSet.Files() {
		jobs, err := s.planFile(ctx, f, opts.EnableParallel, target)
		if err != nil {
			return nil, err
		}
		s.jobs = append(s.jobs, jobs...)
	}
	return s, nil
}

// planFile 仅为支持并行范围读取且身份稳定的远端文件启用串行预取。
func (s *NDJSONSource) planFile(ctx context.Context, file fileset.FileSnapshot, parallel bool, target int64) ([]ndjsonJob, error) {
	if file.Size <= 0 {
		return nil, nil
	}
	caps, err := s.registry.EffectiveCapabilities(ctx, file.URI)
	if err != nil {
		return nil, err
	}
	if !caps.Has(vfs.RandomRead) {
		return nil, fmt.Errorf("json: NDJSON scan requires RandomRead")
	}
	serial := !(parallel && caps.Has(vfs.ParallelRandomRead))
	if serial || file.Size <= target {
		job := ndjsonJob{file: file, length: file.Size, serial: serial}
		if serial && target >= 2<<20 && file.URI.Scheme == "s3" && file.Identity.Stable() && caps.Has(vfs.ParallelRandomRead) {
			job.ahead = &scan.LineReadAhead{}
		}
		return []ndjsonJob{job}, nil
	}
	var offsets []int64
	for base := target; base < file.Size; {
		length := target
		if length > file.Size-base {
			length = file.Size - base
		}
		// Most lines end near the split. Avoid reading the entire range twice.
		for pos, step := int64(0), int64(4096); pos < length; step = min(2*step, defaultNDJSONSerialRangeBytes) {
			n := min(step, length-pos)
			res, err := s.read(ctx, file, base+pos, n)
			if err != nil {
				return nil, err
			}
			rel, ok := FirstNDJSONBoundary(res.Buffer.Bytes())
			res.Buffer.Release()
			if ok {
				abs := base + pos + int64(rel)
				if abs < file.Size {
					offsets = append(offsets, abs)
				}
				break
			}
			pos += n
		}
		base += length
	}
	if len(offsets) == 0 {
		return []ndjsonJob{{file: file, length: file.Size, serial: true}}, nil
	}
	jobs := make([]ndjsonJob, 0, len(offsets)+1)
	start := int64(0)
	for _, end := range offsets {
		if end > start {
			jobs = append(jobs, ndjsonJob{file: file, offset: start, length: end - start})
			start = end
		}
	}
	if start < file.Size {
		jobs = append(jobs, ndjsonJob{file: file, offset: start, length: file.Size - start})
	}
	return jobs, nil
}

// read 为普通读取单独申请缓冲区。
func (s *NDJSONSource) read(ctx context.Context, file fileset.FileSnapshot, off, n int64) (vfs.RangeResult, error) {
	return s.readInto(ctx, file, off, n, nil)
}

// readInto 允许预取覆盖已经完成分帧和解码的窗口。
func (s *NDJSONSource) readInto(ctx context.Context, file fileset.FileSnapshot, off, n int64, reuse *memory.Buffer) (vfs.RangeResult, error) {
	d, err := s.registry.DriverFor(file.URI)
	if err != nil {
		return vfs.RangeResult{}, err
	}
	res, err := vfs.ReadInputRange(ctx, d.ReadRange, vfs.RangeRequest{URI: file.URI, Offset: off, Length: n, Expected: &file.Identity, Tag: memory.TagReadAhead, Reuse: reuse}, s.scope, s.bm)
	if err != nil {
		return res, err
	}
	if res.Buffer == nil {
		return vfs.RangeResult{}, fmt.Errorf("ndjson: missing range buffer at %d", off)
	}
	if got := int64(res.Buffer.Len()); got != n {
		res.Buffer.Release()
		return vfs.RangeResult{}, fmt.Errorf("ndjson: range at %d returned %d bytes, expected %d", off, got, n)
	}
	return res, nil
}
func (s *NDJSONSource) take() (ndjsonJob, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return ndjsonJob{}, false, s.failed
	}
	if n := len(s.remainders); n != 0 {
		j := s.remainders[n-1]
		s.remainders[n-1] = ndjsonJob{}
		s.remainders = s.remainders[:n-1]
		return j, true, nil
	}
	if len(s.jobs) == 0 {
		return ndjsonJob{}, false, nil
	}
	j := s.jobs[0]
	s.jobs[0] = ndjsonJob{}
	s.jobs = s.jobs[1:]
	return j, true, nil
}
func (s *NDJSONSource) pushFront(j ndjsonJob) {
	s.mu.Lock()
	if j.length > 0 && s.failed == nil && !s.closed {
		s.remainders = append(s.remainders, j)
	} else {
		j.release()
	}
	s.mu.Unlock()
}

// release 回收任务独占的资源，已移交后续任务的字段在移交时置空。
func (j *ndjsonJob) release() {
	j.ahead.Close()
	if j.window != nil {
		j.window.Release()
		j.window = nil
	}
	if j.decoder != nil {
		j.decoder.close()
	}
}
func (s *NDJSONSource) Close() error {
	s.fail(nil)
	return nil
}
func (s *NDJSONSource) fail(err error) {
	s.mu.Lock()
	s.closed = true
	if s.failed == nil {
		s.failed = err
	}
	for i := range s.remainders {
		s.remainders[i].release()
	}
	s.jobs = nil
	s.remainders = nil
	s.mu.Unlock()
}
func (s *NDJSONSource) Next(ctx context.Context) (*vector.DataChunk, bool, error) {
	for {
		if err := ctx.Err(); err != nil {
			s.fail(err)
			return nil, false, err
		}
		j, ok, err := s.take()
		if err != nil {
			return nil, false, err
		}
		if !ok {
			return nil, false, nil
		}
		var c *vector.DataChunk
		var rem *ndjsonJob
		if j.serial {
			s.serialMu.Lock()
			c, rem, err = s.runJob(ctx, j)
			s.serialMu.Unlock()
		} else {
			c, rem, err = s.runJob(ctx, j)
		}
		if err != nil {
			err = fmt.Errorf("ndjson: read %s: %w", j.file.URI, err)
			s.fail(err)
			return nil, false, err
		}
		if rem != nil {
			s.pushFront(*rem)
		}
		if c != nil {
			return c, true, nil
		}
	}
}

// runJob 保留满批后的剩余记录，不完整行从行首重读，过长行仍按原策略扩窗。
func (s *NDJSONSource) runJob(ctx context.Context, j ndjsonJob) (*vector.DataChunk, *ndjsonJob, error) {
	defer j.release()
	if j.decoder == nil {
		j.decoder = &recordBatchDecoder{}
	}
	readLength := min(j.length, j.ahead.WindowSize(j.offset, s.serialRangeBytes, s.scope))
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if j.window == nil {
			var res vfs.RangeResult
			var err error
			if j.ahead != nil {
				file := j.file
				res, err = j.ahead.Read(ctx, j.offset, j.length, readLength, 0, s.scope, func(ctx context.Context, off, n int64, reuse *memory.Buffer) (vfs.RangeResult, error) {
					return s.readInto(ctx, file, off, n, reuse)
				})
			} else {
				res, err = s.read(ctx, j.file, j.offset, readLength)
			}
			if err != nil {
				return nil, nil, err
			}
			j.window = res.Buffer
		}
		data := j.window.Bytes()[j.start:]
		final := int64(len(data)) == j.length
		prefix := 0
		if j.offset == 0 {
			data, prefix = trimNDJSONUTF8BOM(data)
		}
		records, consumed, err := frameNDJSONInto(j.decoder.records[:0], data, final, vector.DefaultVectorSize)
		if err != nil {
			return nil, nil, err
		}
		if consumed == 0 && !final {
			// A cached tail may contain only a partial line.
			if j.start == 0 {
				readLength = growNDJSONSerialWindow(readLength, j.length)
			}
			j.ahead.Recycle(j.window)
			j.window, j.start = nil, 0
			j.decoder.close()
			continue
		}
		var chunk *vector.DataChunk
		if len(records) != 0 {
			if s.countOnly && !s.binding.strictSchema {
				err = j.decoder.validate(ctx, records, s.binding.schema.Fields, s.scope, s.bm)
				chunk = &vector.DataChunk{Cardinality: len(records)}
			} else {
				chunk, err = j.decoder.decode(records, s.binding.schema.Fields, s.projection, s.scope, s.bm, recordDecodePolicy{
					preserveWholeNumbers: !s.binding.explicit || s.binding.strictSchema,
					strictSchema:         s.binding.strictSchema,
					validateOnly:         s.countOnly && s.binding.strictSchema,
				})
			}
			if err != nil {
				return nil, nil, err
			}
		}
		used := prefix + consumed
		if int64(used) == j.length {
			return chunk, nil, nil
		}
		clear(records)
		j.decoder.records = records[:0]
		if len(records) < vector.DefaultVectorSize || consumed == len(data) {
			j.ahead.Recycle(j.window)
			j.window, j.start = nil, 0
			j.decoder.close()
		} else {
			j.start += used
		}
		rem := j
		rem.offset += int64(used)
		rem.length -= int64(used)
		j.window, j.decoder, j.ahead = nil, nil, nil
		return chunk, &rem, nil
	}
}

// trimNDJSONUTF8BOM 与 CSV 路径一致地忽略文件起始 BOM；FrameNDJSON 不把 BOM
// 视为空白，若不剥离会污染首条记录的 JSON 解析。
func trimNDJSONUTF8BOM(data []byte) ([]byte, int) {
	if len(data) >= 3 && data[0] == 0xEF && data[1] == 0xBB && data[2] == 0xBF {
		return data[3:], 3
	}
	return data, 0
}

func growNDJSONSerialWindow(current, remaining int64) int64 {
	if current >= remaining {
		return remaining
	}
	next := current * 2
	if next <= current || next > remaining {
		return remaining
	}
	return next
}
