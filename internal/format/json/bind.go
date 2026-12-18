package json

import (
	"context"
	"errors"
	"fmt"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/introspection"
	"github.com/steamwo/fssql/internal/storage/fileset"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

const (
	defaultJSONSampleBytes int64 = 1 << 20
	defaultJSONMaxBytes    int64 = 8 << 20
	defaultJSONMaxRows           = 2048
	maxJSONStructuralDepth       = 256
)

var errJSONNeedMoreData = errors.New("json: source sample needs more data")

// JSONBindOptions 控制普通 JSON source 的 bounded schema inference。
type JSONBindOptions struct {
	FileSet        fileset.PlanOptions // FileSet 交给统一 FileSetPlanner 冻结 source identity。
	SampleBytes    int64               // SampleBytes 是首次 inference sample 上限。
	MaxSampleBytes int64               // MaxSampleBytes 是 inference 的绝对读取上限；不会 silent whole-file fallback。
	MaxRows        int                 // MaxRows 限制 schema inference 参与的 object 数量。
}

// JSONBinding 是 Query/Inspect 共用的普通 JSON source Bind 结果。
type JSONBinding struct {
	scanSet      *fileset.ScanSet // scanSet 是 statement 内不可变文件集合。
	schema       InferredSchema   // schema 来自现有 InferRecords typed inference。
	schemaFiles  int              // files that actually contributed sampled records
	explicit     bool
	strictSchema bool
}

// ScanSet 返回冻结 ScanSet；调用方不得修改其文件身份。
func (b JSONBinding) ScanSet() *fileset.ScanSet { return b.scanSet }

// Schema 返回 schema 深拷贝，避免 LIST/STRUCT metadata slice/pointer 被调用方修改。
func (b JSONBinding) Schema() InferredSchema {
	return InferredSchema{Fields: cloneJSONFields(b.schema.Fields), SampleRows: b.schema.SampleRows}
}

// MatchedFiles 返回冻结 ScanSet 命中的文件数。
func (b JSONBinding) MatchedFiles() int {
	if b.scanSet == nil {
		return 0
	}
	return b.scanSet.MatchedFiles()
}

// Fingerprint 返回 FileSetPlanner 产生的 immutable dataset fingerprint。
func (b JSONBinding) Fingerprint() string {
	if b.scanSet == nil {
		return ""
	}
	return b.scanSet.Fingerprint()
}

// JSONBinder 是普通 JSON query/introspection 唯一 schema Bind 入口。
type JSONBinder struct {
	registry         *vfs.Registry         // registry 是统一 VFS capability/driver registry。
	planner          *fileset.Planner      // planner 先冻结 ScanSet 再读取 sample。
	scope            *memory.Scope         // scope 约束 sample buffer 的 managed memory ownership。
	bm               *memory.BufferManager // bm 创建 managed range buffer。
	statementSamples fileset.StatementSampleMemo[textSourceSample]
}

// NewJSONBinder 创建普通 JSON SourceBinder。
func NewJSONBinder(registry *vfs.Registry, scope *memory.Scope, bm *memory.BufferManager) (*JSONBinder, error) {
	if registry == nil || scope == nil || bm == nil {
		return nil, errors.New("json: source binder requires registry, memory scope, and buffer manager")
	}
	return &JSONBinder{registry: registry, planner: fileset.NewPlanner(registry), scope: scope, bm: bm}, nil
}

type textSourceSample struct {
	schema InferredSchema
	files  int
}

// BindStatement uses the default SQL reader options. The binder must belong to
// the current statement. Re-plan (and recheck identity) before sharing a sample.
func (b *JSONBinder) BindStatement(ctx context.Context, pattern string) (JSONBinding, error) {
	return b.bind(ctx, pattern, JSONBindOptions{}, true)
}

// Bind 是 read_json 与 Source Introspection 共用的 schema-resolution path。
// 它只做 bounded sample inference；不会因为 sample 不足静默读取整个大文件。
func (b *JSONBinder) Bind(ctx context.Context, pattern string, opts JSONBindOptions) (JSONBinding, error) {
	return b.bind(ctx, pattern, opts, false)
}

func (b *JSONBinder) bind(ctx context.Context, pattern string, opts JSONBindOptions, statement bool) (JSONBinding, error) {
	source := pattern
	if b == nil || b.registry == nil || b.planner == nil || b.scope == nil || b.bm == nil {
		return JSONBinding{}, errors.New("json: uninitialized source binder")
	}
	pattern, fileOpts, declared, err := fileOptions(pattern, opts.FileSet, b.registry)
	if err != nil {
		return JSONBinding{}, err
	}
	scanSet, err := b.planner.Plan(ctx, pattern, fileOpts)
	if err != nil {
		return JSONBinding{}, err
	}
	if len(declared.columns) != 0 {
		return JSONBinding{scanSet: scanSet, schema: InferredSchema{Fields: declared.columns}, explicit: true, strictSchema: declared.strict}, nil
	}
	if statement {
		if sample, ok := b.statementSamples.Lookup(source, scanSet.Fingerprint()); ok {
			return JSONBinding{scanSet: scanSet, schema: sample.schema, schemaFiles: sample.files}, nil
		}
	}
	schema, schemaFiles, err := inferFileSetRecords(ctx, b.registry, scanSet.Files(), b.scope, b.bm, sourceSampleOptions{
		bytes: opts.SampleBytes, maxBytes: opts.MaxSampleBytes, rows: opts.MaxRows, frame: FrameJSONRecords,
	})
	if err != nil {
		return JSONBinding{}, err
	}
	if statement {
		b.statementSamples.Remember(source, scanSet.Fingerprint(), textSourceSample{schema: schema, files: schemaFiles})
	}
	return JSONBinding{scanSet: scanSet, schema: schema, schemaFiles: schemaFiles}, nil
}

// InspectSource 将同一个 JSON Bind 结果投影为统一 SourceReport。
func (b *JSONBinder) InspectSource(ctx context.Context, pattern string, opts JSONBindOptions) (introspection.SourceReport, error) {
	binding, err := b.Bind(ctx, pattern, opts)
	if err != nil {
		return introspection.SourceReport{}, err
	}
	if binding.explicit {
		return introspection.NewSourceReport(binding.Schema().Fields, introspection.SchemaSourceExplicit, introspection.ConfidenceExact, binding.MatchedFiles(), 0, binding.Fingerprint(), false, false), nil
	}
	return introspection.NewSourceReport(
		binding.Schema().Fields,
		introspection.SchemaSourceSampleInferred,
		introspection.ConfidenceSampled,
		binding.MatchedFiles(), binding.schemaFiles, binding.Fingerprint(), false, false,
	), nil
}

// FrameJSONRecords 从 bounded sample 中提取 top-level object rows。
// 支持单 object、object array 与 whitespace-separated object values；不使用 map[string]any。
func FrameJSONRecords(input []byte, final bool, maxRows int) ([][]byte, error) {
	if maxRows <= 0 {
		maxRows = defaultJSONMaxRows
	}
	var state jsonRuntimeFrameState
	records, _, _, needMore, err := frameRuntimeJSON(input, final, maxRows, &state)
	if err == nil && needMore && len(records) == 0 {
		err = errJSONNeedMoreData
	}
	return records, err
}

func scanJSONValueEnd(data []byte, start int) (end int, complete bool, err error) {
	if start < 0 || start >= len(data) {
		return 0, false, nil
	}
	open := data[start]
	if open != '{' && open != '[' {
		return 0, false, fmt.Errorf("json: expected object/array value")
	}
	stack := make([]byte, 0, 16)
	inString := false
	escaped := false
	for i := start; i < len(data); i++ {
		c := data[i]
		if inString {
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' {
				escaped = true
				continue
			}
			if c == '"' {
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '{', '[':
			if len(stack) >= maxJSONStructuralDepth {
				return 0, false, fmt.Errorf("json: structural nesting exceeds %d", maxJSONStructuralDepth)
			}
			stack = append(stack, c)
		case '}', ']':
			if len(stack) == 0 {
				return 0, false, fmt.Errorf("json: unexpected closing delimiter")
			}
			top := stack[len(stack)-1]
			if (top == '{' && c != '}') || (top == '[' && c != ']') {
				return 0, false, fmt.Errorf("json: mismatched closing delimiter")
			}
			stack = stack[:len(stack)-1]
			if len(stack) == 0 {
				return i + 1, true, nil
			}
		}
	}
	return 0, false, nil
}

// skipJSONSpace 跳过 JSON grammar 允许的 ASCII whitespace。
func skipJSONSpace(data []byte, pos int) int {
	for pos < len(data) {
		switch data[pos] {
		case ' ', '\t', '\r', '\n':
			pos++
		default:
			return pos
		}
	}
	return pos
}

// cloneJSONFields 深拷贝 LIST/STRUCT schema metadata，保持 Binding snapshot 不可变。
func cloneJSONFields(fields []types.StructField) []types.StructField {
	out := make([]types.StructField, len(fields))
	for i, field := range fields {
		out[i] = types.StructField{Name: field.Name, Type: cloneJSONType(field.Type)}
	}
	return out
}

// cloneJSONType 递归复制复杂 LogicalType metadata。
func cloneJSONType(t types.LogicalType) types.LogicalType {
	out := t
	if t.Child != nil {
		child := cloneJSONType(*t.Child)
		out.Child = &child
	}
	if t.Fields != nil {
		out.Fields = cloneJSONFields(t.Fields)
	}
	return out
}
