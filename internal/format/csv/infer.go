package csv

import (
	"bytes"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
)

// InferenceOptions bounds CSV schema inference. MaxRows counts data rows, not
// the optional header row. Inference is intentionally sampled; callers surface
// that fact through the source-introspection confidence contract.
type InferenceOptions struct {
	Candidates []types.LogicalType
	DateFormat string
	TimestampFormat string
	Lex         LexConfig
	Header      bool
	Final       bool
	NullLiteral []byte
	MaxRows     int
	rawHeaderNames bool // Keep verbatim decoded names when comparing with an explicit schema.
}

// InferredSchema is the single CSV inference result intended to be embedded in
// CSV SourceBinding. Introspection must consume that binding rather than call a
// separate inference path.
type InferredSchema struct {
	Formats []string
	Fields     []types.StructField
	SampleRows int
}

type inferredKind uint8

const (
	kindUnknown inferredKind = iota
	kindBoolean
	kindBigInt
	kindDouble
	kindDate
	kindTimestamp
	kindTimestampTZ
	kindVarchar
)

// InferSchema uses the same quote-aware Machine as execution decoding and keeps
// field scratch space in managed memory. The returned schema metadata is small
// control-plane state and may live on the Go heap.
func InferSchema(input []byte, opts InferenceOptions, scope *memory.Scope, bm *memory.BufferManager) (InferredSchema, error) {
	if scope == nil || bm == nil {
		return InferredSchema{}, fmt.Errorf("csv: managed memory scope and buffer manager are required")
	}
	if opts.Lex == (LexConfig{}) {
		opts.Lex = DefaultLexConfig()
	}
	if opts.MaxRows <= 0 {
		opts.MaxRows = 2048
	}
	m, err := NewMachine(opts.Lex)
	if err != nil {
		return InferredSchema{}, err
	}

	initial := 256
	if len(input) < initial {
		initial = len(input)
	}
	if initial < 1 {
		initial = 1
	}
	scratch, err := bm.Allocate(scope, memory.TagCSVDecode, initial)
	if err != nil {
		return InferredSchema{}, err
	}
	defer scratch.Release()
	scratchBytes := scratch.Bytes()
	used := 0

	type columnSample struct {
		kind        inferredKind
		pendingKind inferredKind
		rejectedAt  []int // First rejecting record per candidate, numbered from one.
	}
	var names []string
	var columns []columnSample
	candidates := inferenceCandidates(opts)
	row := 0
	col := 0
	dataRows := 0
	quotedField := false
	stop := false

	appendByte := func(b byte) error {
		if used == len(scratchBytes) {
			newCap := len(scratchBytes) * 2
			if newCap < 64 {
				newCap = 64
			}
			if err := scratch.Resize(newCap, nil); err != nil {
				return err
			}
			scratchBytes = scratch.Bytes()
		}
		scratchBytes[used] = b
		used++
		return nil
	}
	finishField := func() error {
		raw := scratchBytes[:used]
		if row == 0 {
			columns = append(columns, columnSample{})
		} else if col >= len(columns) {
			return fmt.Errorf("csv: row %d has more than %d columns", row+1, len(columns))
		}
		if row == 0 && opts.Header {
			names = append(names, string(raw))
		} else {
			column := &columns[col]
			column.pendingKind = observeKind(raw, csvFieldNullLiteral(opts.NullLiteral, quotedField))
			if column.pendingKind != kindUnknown {
				if column.rejectedAt == nil {
					column.rejectedAt = make([]int, len(candidates))
				}
				for i, candidate := range candidates {
					if column.rejectedAt[i] == 0 && !candidateAccepts(raw, candidate) {
						column.rejectedAt[i] = row + 1
					}
				}
			}
		}
		used = 0
		col++
		quotedField = false
		return nil
	}
	finishRecord := func() error {
		if row == 0 {
			if len(columns) == 0 {
				return fmt.Errorf("csv: first row contains no columns")
			}
		} else if col != len(columns) {
			return fmt.Errorf("csv: row %d has %d columns, want %d", row+1, col, len(columns))
		}
		if row > 0 || !opts.Header {
			for i := range columns {
				column := &columns[i]
				column.kind = mergeKind(column.kind, column.pendingKind)
			}
			dataRows++
		}
		row++
		col = 0
		if dataRows >= opts.MaxRows {
			stop = true
		}
		return nil
	}

	for i := 0; i < len(input) && !stop; i++ {
		// 在 lexer 消耗首字节前记录引号状态，供字段级 NULL 判定使用。
		if m.State() == StateFieldStart {
			quotedField = input[i] == opts.Lex.Quote
		}
		event, stepErr := m.Step(input[i])
		if stepErr != nil {
			return InferredSchema{}, stepErr
		}
		if event.Has(EventData) {
			if err := appendByte(input[i]); err != nil {
				return InferredSchema{}, err
			}
		}
		if event.Has(EventFieldEnd) {
			if err := finishField(); err != nil {
				return InferredSchema{}, err
			}
		}
		if event.Has(EventRecordEnd) {
			if err := finishRecord(); err != nil {
				return InferredSchema{}, err
			}
		}
	}

	if !stop && opts.Final {
		if err := m.Finish(); err != nil {
			return InferredSchema{}, err
		}
		if col > 0 || used > 0 || m.State() != StateFieldStart || (row == 0 && len(input) > 0) {
			if err := finishField(); err != nil {
				return InferredSchema{}, err
			}
			if err := finishRecord(); err != nil {
				return InferredSchema{}, err
			}
		}
	}
	if row == 0 {
		return InferredSchema{}, fmt.Errorf("csv: no complete rows available for schema inference")
	}
	if opts.Header {
		if !opts.rawHeaderNames {
			names = normalizeHeaderNames(names)
		}
	} else {
		names = make([]string, len(columns))
		for i := range names {
			names[i] = fmt.Sprintf("column%d", i)
		}
	}
	fields := make([]types.StructField, len(columns))
	formats := make([]string, len(columns))
	useCandidates := opts.Candidates != nil || opts.DateFormat != "" || opts.TimestampFormat != ""
	for i, column := range columns {
		fields[i] = types.StructField{Name: names[i], Type: kindLogicalType(column.kind)}
		if column.kind == kindUnknown || (!useCandidates && column.kind != kindVarchar) {
			continue
		}
		for j, rejectedAt := range column.rejectedAt {
			// row counts complete records. A rejection from the truncated tail does not count.
			if rejectedAt != 0 && rejectedAt <= row {
				continue
			}
			candidate := candidates[j]
			if useCandidates || candidate.typ.ID == types.DateType || candidate.typ.ID == types.TimestampType {
				fields[i].Type = candidate.typ
				formats[i] = candidate.format
			}
			break
		}
	}
	return InferredSchema{Fields: fields, SampleRows: dataRows, Formats: formats}, nil
}

// csvFieldNullLiteral 统一推断与执行的字段 NULL 字面量规则。
func csvFieldNullLiteral(encoded []byte, quoted bool) []byte {
	if quoted && !csvQuotedNullAllowed(encoded) {
		return nil
	}
	return effectiveCSVNullLiteral(encoded)
}

func observeKind(raw, nullLiteral []byte) inferredKind {
	if nullLiteral != nil && bytes.Equal(raw, nullLiteral) {
		return kindUnknown
	}
	if _, ok := parseBool(raw); ok {
		return kindBoolean
	}
	if _, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
		return kindBigInt
	}
	if value, err := strconv.ParseFloat(string(raw), 64); err == nil && !math.IsInf(value, 0) {
		return kindDouble
	}
	if _, err := time.Parse("2006-01-02", string(raw)); err == nil {
		return kindDate
	}
	if _, err := parseTimestamp(raw, types.TimestampTZType()); err == nil {
		return kindTimestampTZ
	}
	if _, err := parseTimestamp(raw, types.LogicalType{ID: types.TimestampType}); err == nil {
		return kindTimestamp
	}
	return kindVarchar
}

func mergeKind(current, observed inferredKind) inferredKind {
	if observed == kindUnknown {
		return current
	}
	if current == kindUnknown || current == observed {
		return observed
	}
	if (current == kindBigInt && observed == kindDouble) || (current == kindDouble && observed == kindBigInt) {
		return kindDouble
	}
	if (current == kindDate && observed == kindTimestamp) || (current == kindTimestamp && observed == kindDate) {
		return kindTimestamp
	}
	return kindVarchar
}

func kindLogicalType(kind inferredKind) types.LogicalType {
	switch kind {
	case kindBoolean:
		return types.LogicalType{ID: types.Boolean}
	case kindBigInt:
		return types.LogicalType{ID: types.BigInt}
	case kindDouble:
		return types.LogicalType{ID: types.Double}
	case kindDate:
		return types.LogicalType{ID: types.DateType}
	case kindTimestamp:
		return types.LogicalType{ID: types.TimestampType}
	case kindTimestampTZ:
		return types.TimestampTZType()
	default:
		return types.LogicalType{ID: types.Varchar}
	}
}

func normalizeHeaderNames(names []string) []string {
	out := make([]string, len(names))
	seen := make(map[string]int, len(names))
	for i, name := range names {
		if name == "" {
			name = fmt.Sprintf("column%d", i)
		}
		base := name
		if count := seen[base]; count > 0 {
			for suffix := count; ; suffix++ {
				candidate := fmt.Sprintf("%s_%d", base, suffix)
				if _, exists := seen[candidate]; !exists {
					name = candidate
					seen[base] = suffix + 1
					break
				}
			}
		}
		seen[name]++
		out[i] = name
	}
	return out
}
