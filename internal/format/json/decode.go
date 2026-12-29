package json

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
)

type vectorPlan struct {
	typ      types.LogicalType
	selected bool
	count    int
	next     int
	children []*vectorPlan
}

func initPlan(p *vectorPlan, t types.LogicalType) error {
	p.typ, p.selected = t, true
	switch t.ID {
	case types.Struct:
		p.children = make([]*vectorPlan, len(t.Fields))
		for i, f := range t.Fields {
			p.children[i] = &vectorPlan{}
			if err := initPlan(p.children[i], f.Type); err != nil {
				return err
			}
		}
	case types.List:
		if t.Child == nil {
			return fmt.Errorf("json: LIST has nil child")
		}
		p.children = []*vectorPlan{{}}
		return initPlan(p.children[0], *t.Child)
	}
	return nil
}
func setInstances(p *vectorPlan, n int) {
	p.count = n
	p.next = 0
	if p.typ.ID == types.List {
		n = 0 // Children are counted from this batch, including nested LISTs.
	}
	for _, c := range p.children {
		setInstances(c, n)
	}
}
func addInstance(p *vectorPlan) {
	p.count++
	if p.typ.ID == types.Struct {
		for _, c := range p.children {
			addInstance(c)
		}
	}
}

// Projection depends only on schema paths, never on the current record.
// LIST elements share their parent's path; STRUCT fields extend it.
func selectPlan(p *vectorPlan, projection ProjectedPathSet, path []string) {
	if projection.Empty() {
		return
	}
	p.selected = projection.Relevant(path)
	for i, child := range p.children {
		childPath := path
		if p.typ.ID == types.Struct {
			childPath = append(path, p.typ.Fields[i].Name)
		}
		selectPlan(child, projection, childPath)
	}
}
func allocatePlan(p *vectorPlan, scope *memory.Scope, bm *memory.BufferManager) (*vector.Vector, error) {
	v, err := vector.NewFlat(scope, bm, p.typ, p.count)
	if err != nil {
		return nil, err
	}
	v.SetAllNull()
	if len(p.children) == 0 {
		return v, nil
	}
	children := make([]*vector.Vector, 0, len(p.children))
	for _, cp := range p.children {
		c, err := allocatePlan(cp, scope, bm)
		if err != nil {
			for _, x := range children {
				x.Release()
			}
			v.Release()
			return nil, err
		}
		children = append(children, c)
	}
	v.SetChildren(children...)
	return v, nil
}

type typedDecoder struct {
	scratch               *memory.Buffer
	recordSeen            []bool // Reused by sequential record passes; nested objects keep local state.
	fieldSchema           []types.StructField
	fieldIndex            map[string]int
	fieldIndexReservation *memory.Reservation
	fieldSlots            []int // Last verified unescaped key at each root object position, bounded by schema width.
	policy                recordDecodePolicy
}

func newTypedDecoder(scope *memory.Scope, bm *memory.BufferManager) (*typedDecoder, error) {
	b, err := bm.Allocate(scope, memory.TagJSONDecode, 256)
	if err != nil {
		return nil, err
	}
	return &typedDecoder{scratch: b}, nil
}
func (d *typedDecoder) close() {
	if d.fieldIndexReservation != nil {
		d.fieldIndex = nil
		d.fieldSchema = nil
		d.fieldSlots = nil
		d.fieldIndexReservation.Release()
		d.fieldIndexReservation = nil
	}
	if d.scratch != nil {
		d.scratch.Release()
		d.scratch = nil
	}
}

// indexFields indexes wide root objects once per batch. Small and nested
// schemas keep the linear path; a tight budget can also use that path.
func (d *typedDecoder) indexFields(fields []types.StructField, scope *memory.Scope) error {
	if len(fields) <= 8 {
		return nil
	}
	// Account for map metadata before allocation; names borrow the schema.
	reservation, err := scope.Reserve(memory.TagMetadata, int64(len(fields))*88)
	if errors.Is(err, memory.ErrLimitExceeded) {
		return nil
	}
	if err != nil {
		return err
	}
	d.fieldIndexReservation = reservation
	d.fieldSchema = fields
	d.fieldIndex = make(map[string]int, len(fields))
	uniqueNames := true
	for i, field := range fields {
		// Preserve the first-match behavior of the linear lookup.
		if _, exists := d.fieldIndex[field.Name]; !exists {
			d.fieldIndex[field.Name] = i
		} else {
			uniqueNames = false
		}
	}
	if uniqueNames {
		d.fieldSlots = make([]int, len(fields))
		for i, field := range fields {
			d.fieldSlots[i] = i
			if strings.IndexByte(field.Name, '\\') >= 0 {
				d.fieldSlots[i] = -1 // An escaped token must always be decoded.
			}
		}
	}
	return nil
}

func (d *typedDecoder) findRootField(raw []byte, ordinal int, fields []types.StructField) (int, error) {
	if ordinal < len(d.fieldSlots) {
		i := d.fieldSlots[ordinal]
		if i >= 0 && bytes.Equal(raw, []byte(fields[i].Name)) {
			return i, nil
		}
		i, err := d.findField(raw, fields)
		if err == nil && i >= 0 && strings.IndexByte(fields[i].Name, '\\') < 0 {
			d.fieldSlots[ordinal] = i
		} else {
			d.fieldSlots[ordinal] = -1
		}
		return i, err
	}
	return d.findField(raw, fields)
}

func (d *typedDecoder) ensureScratch(n int) error {
	if n < 1 {
		n = 1
	}
	if d.scratch.Len() >= n {
		return nil
	}
	cap := d.scratch.Len()
	if cap < 1 {
		cap = 1
	}
	for cap < n {
		cap *= 2
	}
	return d.scratch.Resize(cap, nil)
}
func (d *typedDecoder) decodedString(raw []byte) ([]byte, error) {
	if !bytes.ContainsRune(raw, '\\') {
		return raw, nil
	}
	if err := d.ensureScratch(len(raw)); err != nil {
		return nil, err
	}
	return UnescapeString(raw, d.scratch.Bytes()[:0])
}
func (d *typedDecoder) findField(raw []byte, fields []types.StructField) (int, error) {
	decoded, err := d.decodedString(raw)
	if err != nil {
		return -1, err
	}
	if d.fieldIndex != nil && len(fields) == len(d.fieldSchema) && &fields[0] == &d.fieldSchema[0] {
		if index, ok := d.fieldIndex[string(decoded)]; ok {
			return index, nil
		}
		return -1, nil
	}
	for i, f := range fields {
		if len(decoded) == len(f.Name) && bytes.Equal(decoded, []byte(f.Name)) {
			return i, nil
		}
	}
	return -1, nil
}

type recordDecodePolicy struct {
	preserveWholeNumbers bool
	strictSchema         bool
	validateOnly         bool // Exact scalar validation for a strict cardinality-only scan.
}

func DecodeRecords(records [][]byte, schema []types.StructField, projection ProjectedPathSet, scope *memory.Scope, bm *memory.BufferManager) (*vector.DataChunk, error) {
	return decodeRecordsWithPolicy(records, schema, projection, scope, bm, recordDecodePolicy{})
}

func decodeRecordsWithPolicy(records [][]byte, schema []types.StructField, projection ProjectedPathSet, scope *memory.Scope, bm *memory.BufferManager, policy recordDecodePolicy) (*vector.DataChunk, error) {
	var batch recordBatchDecoder
	defer batch.close()
	return batch.decode(records, schema, projection, scope, bm, policy)
}

// One scan cursor owns a fixed schema, projection and policy. Plans contain
// counters only, never references to vectors returned to the consumer.
type recordBatchDecoder struct {
	records    [][]byte
	plans      []vectorPlan
	needsCount bool
	decoder    *typedDecoder
}

func (b *recordBatchDecoder) close() {
	if b.decoder != nil {
		b.decoder.close()
		b.decoder = nil
	}
}

func (b *recordBatchDecoder) prepare(schema []types.StructField, projection ProjectedPathSet, scope *memory.Scope, bm *memory.BufferManager, policy recordDecodePolicy, rows int) error {
	if b.plans == nil && !policy.validateOnly {
		plans := make([]vectorPlan, len(schema))
		for i, f := range schema {
			if err := initPlan(&plans[i], f.Type); err != nil {
				return err
			}
			selectPlan(&plans[i], projection, []string{f.Name})
			if projectedList(f.Type, projection, []string{f.Name}) {
				b.needsCount = true
			}
		}
		b.plans = plans
	}
	for i := range b.plans {
		setInstances(&b.plans[i], rows)
	}
	if b.decoder == nil {
		d, err := newTypedDecoder(scope, bm)
		if err != nil {
			return err
		}
		if err := d.indexFields(schema, scope); err != nil {
			d.close()
			return err
		}
		d.recordSeen = make([]bool, len(schema))
		d.policy = policy
		b.decoder = d
	}
	return nil
}

func (b *recordBatchDecoder) decode(records [][]byte, schema []types.StructField, projection ProjectedPathSet, scope *memory.Scope, bm *memory.BufferManager, policy recordDecodePolicy) (*vector.DataChunk, error) {
	if scope == nil || bm == nil {
		return nil, fmt.Errorf("json: managed memory required")
	}
	if len(schema) == 0 {
		return nil, fmt.Errorf("json: empty schema")
	}
	if len(records) > vector.DefaultVectorSize {
		return nil, fmt.Errorf("json: batch exceeds vector size")
	}
	if policy.validateOnly && !policy.strictSchema {
		return nil, fmt.Errorf("json: validation-only payload requires strict schema")
	}
	if err := b.prepare(schema, projection, scope, bm, policy, len(records)); err != nil {
		return nil, err
	}
	d, plans := b.decoder, b.plans
	if policy.validateOnly {
		for _, rec := range records {
			if err := d.decodeRecord(rec, 0, schema, nil, nil); err != nil {
				return nil, err
			}
		}
		return &vector.DataChunk{Cardinality: len(records)}, nil
	}
	// Scalar/STRUCT vectors already have an exact row count. Only a selected
	// LIST needs an element-count pass before managed child-vector allocation.
	if b.needsCount {
		for _, rec := range records {
			if err := d.countRecord(rec, schema, plans); err != nil {
				return nil, err
			}
		}
	}
	cols := make([]*vector.Vector, 0, len(plans))
	for i := range plans {
		p := &plans[i]
		var v *vector.Vector
		var err error
		if p.selected {
			v, err = allocatePlan(p, scope, bm)
		} else {
			v, err = vector.NewNullConstant(p.typ, len(records))
		}
		if err != nil {
			for _, c := range cols {
				c.Release()
			}
			return nil, err
		}
		cols = append(cols, v)
	}
	chunk, err := vector.NewDataChunk(cols...)
	if err != nil {
		for _, c := range cols {
			c.Release()
		}
		return nil, err
	}
	for row, rec := range records {
		if err := d.decodeRecord(rec, row, schema, plans, chunk.Columns); err != nil {
			chunk.Release()
			return nil, err
		}
	}
	return chunk, nil
}

func (d *typedDecoder) countRecord(rec []byte, schema []types.StructField, plans []vectorPlan) error {
	t := NewTokenizer(rec)
	first, err := t.Next()
	if err != nil {
		return err
	}
	if first.Kind != TokenLBrace {
		return fmt.Errorf("json: record must be object")
	}
	seen := d.recordSeen
	clear(seen)
	key, err := t.Next()
	if err != nil {
		return err
	}
	if key.Kind == TokenRBrace {
		return ensureEOF(t)
	}
	fieldOrdinal := 0
	for {
		if key.Kind != TokenString {
			return fmt.Errorf("json: expected object key")
		}
		idx, err := d.findRootField(key.Raw, fieldOrdinal, schema)
		fieldOrdinal++
		if err != nil {
			return err
		}
		colon, err := t.Next()
		if err != nil {
			return err
		}
		if colon.Kind != TokenColon {
			return fmt.Errorf("json: expected colon")
		}
		value, err := t.Next()
		if err != nil {
			return err
		}
		if idx >= 0 {
			if seen[idx] {
				return fmt.Errorf("json: duplicate field %q", schema[idx].Name)
			}
			seen[idx] = true
			if plans[idx].selected {
				if err := d.countValue(t, value, schema[idx].Type, &plans[idx], 1); err != nil {
					return err
				}
			} else if err := SkipValue(t, value); err != nil {
				return err
			}
		} else if err := SkipValue(t, value); err != nil {
			return err
		}
		sep, err := t.Next()
		if err != nil {
			return err
		}
		if sep.Kind == TokenRBrace {
			break
		}
		if sep.Kind != TokenComma {
			return fmt.Errorf("json: expected comma or }")
		}
		key, err = t.Next()
		if err != nil {
			return err
		}
	}
	return ensureEOF(t)
}
func (d *typedDecoder) countValue(t *Tokenizer, first Token, typ types.LogicalType, plan *vectorPlan, depth int) error {
	if first.Kind == TokenNull {
		return nil
	}
	switch typ.ID {
	case types.List:
		if first.Kind != TokenLBracket {
			return SkipValue(t, first)
		}
		next, err := t.Next()
		if err != nil {
			return err
		}
		if next.Kind == TokenRBracket {
			return nil
		}
		for {
			addInstance(plan.children[0])
			if err := d.countValue(t, next, *typ.Child, plan.children[0], depth); err != nil {
				return err
			}
			sep, err := t.Next()
			if err != nil {
				return err
			}
			if sep.Kind == TokenRBracket {
				return nil
			}
			if sep.Kind != TokenComma {
				return fmt.Errorf("json: expected comma or ]")
			}
			next, err = t.Next()
			if err != nil {
				return err
			}
		}
	case types.Struct:
		if first.Kind != TokenLBrace {
			return SkipValue(t, first)
		}
		key, err := t.Next()
		if err != nil {
			return err
		}
		if key.Kind == TokenRBrace {
			return nil
		}
		seen := make([]bool, len(typ.Fields))
		for {
			if key.Kind != TokenString {
				return fmt.Errorf("json: expected struct key")
			}
			idx, err := d.findField(key.Raw, typ.Fields)
			if err != nil {
				return err
			}
			colon, err := t.Next()
			if err != nil {
				return err
			}
			if colon.Kind != TokenColon {
				return fmt.Errorf("json: expected colon")
			}
			value, err := t.Next()
			if err != nil {
				return err
			}
			if idx >= 0 {
				if seen[idx] {
					return fmt.Errorf("json: duplicate struct field %q", typ.Fields[idx].Name)
				}
				seen[idx] = true
				if depth >= maxJSONDepth {
					return fmt.Errorf("json: nesting too deep")
				}
				if plan.children[idx].selected {
					if err := d.countValue(t, value, typ.Fields[idx].Type, plan.children[idx], depth+1); err != nil {
						return err
					}
				} else if err := SkipValue(t, value); err != nil {
					return err
				}
			} else if err := SkipValue(t, value); err != nil {
				return err
			}
			sep, err := t.Next()
			if err != nil {
				return err
			}
			if sep.Kind == TokenRBrace {
				return nil
			}
			if sep.Kind != TokenComma {
				return fmt.Errorf("json: expected comma or }")
			}
			key, err = t.Next()
			if err != nil {
				return err
			}
		}
	default:
		return SkipValue(t, first)
	}
}

func (d *typedDecoder) decodeRecord(rec []byte, row int, schema []types.StructField, plans []vectorPlan, cols []*vector.Vector) error {
	t := NewTokenizer(rec)
	first, err := t.Next()
	if err != nil {
		return err
	}
	if first.Kind != TokenLBrace {
		return fmt.Errorf("json: record must be object")
	}
	seen := d.recordSeen
	clear(seen)
	key, err := t.Next()
	if err != nil {
		return err
	}
	if key.Kind == TokenRBrace {
		return d.finishRecord(t, seen, schema)
	}
	fieldOrdinal := 0
	for {
		if key.Kind != TokenString {
			return fmt.Errorf("json: expected object key")
		}
		idx, err := d.findRootField(key.Raw, fieldOrdinal, schema)
		fieldOrdinal++
		if err != nil {
			return err
		}
		colon, err := t.Next()
		if err != nil {
			return err
		}
		if colon.Kind != TokenColon {
			return fmt.Errorf("json: expected colon")
		}
		value, err := t.Next()
		if err != nil {
			return err
		}
		if idx >= 0 {
			if seen[idx] {
				return fmt.Errorf("json: duplicate field %q", schema[idx].Name)
			}
			seen[idx] = true
			selected := !d.policy.validateOnly && plans[idx].selected
			if selected || d.policy.strictSchema {
				var plan *vectorPlan
				var dst *vector.Vector
				if selected {
					plan, dst = &plans[idx], cols[idx]
				}
				if err := d.decodeValue(t, value, schema[idx].Type, plan, dst, row, 1); err != nil {
					return fmt.Errorf("json: field %s: %w", schema[idx].Name, err)
				}
			} else if err := SkipValue(t, value); err != nil {
				return err
			}
		} else if d.policy.strictSchema {
			return fmt.Errorf("json: unexpected field %q", key.Raw)
		} else if err := SkipValue(t, value); err != nil {
			return err
		}
		sep, err := t.Next()
		if err != nil {
			return err
		}
		if sep.Kind == TokenRBrace {
			break
		}
		if sep.Kind != TokenComma {
			return fmt.Errorf("json: expected comma or }")
		}
		key, err = t.Next()
		if err != nil {
			return err
		}
	}
	return d.finishRecord(t, seen, schema)
}

func (d *typedDecoder) finishRecord(t *Tokenizer, seen []bool, schema []types.StructField) error {
	if d.policy.strictSchema {
		for i, present := range seen {
			if !present {
				return fmt.Errorf("json: missing field %q", schema[i].Name)
			}
		}
	}
	return ensureEOF(t)
}

func (d *typedDecoder) decodeValue(t *Tokenizer, first Token, typ types.LogicalType, plan *vectorPlan, dst *vector.Vector, row, depth int) error {
	if first.Kind == TokenNull {
		if dst != nil {
			dst.SetNull(row)
		}
		return nil
	}
	switch typ.ID {
	case types.Boolean:
		if first.Kind == TokenTrue {
			if dst != nil {
				dst.SetBool(row, true)
			}
			return nil
		}
		if first.Kind == TokenFalse {
			if dst != nil {
				dst.SetBool(row, false)
			}
			return nil
		}
		return fmt.Errorf("expected BOOLEAN")
	case types.Integer:
		if first.Kind != TokenNumber {
			return fmt.Errorf("expected INTEGER")
		}
		v, err := parseInt64(first.Raw)
		if err != nil || v < math.MinInt32 || v > math.MaxInt32 {
			return fmt.Errorf("invalid INTEGER")
		}
		if dst != nil {
			dst.SetInt32(row, int32(v))
		}
		return nil
	case types.BigInt:
		if first.Kind != TokenNumber {
			return fmt.Errorf("expected BIGINT")
		}
		v, err := parseInt64(first.Raw)
		if err != nil {
			return fmt.Errorf("invalid BIGINT")
		}
		if dst != nil {
			dst.SetInt64(row, v)
		}
		return nil
	case types.Float:
		if first.Kind != TokenNumber {
			return fmt.Errorf("expected FLOAT")
		}
		v, err := strconv.ParseFloat(string(first.Raw), 32)
		if err != nil || math.IsInf(v, 0) {
			return fmt.Errorf("invalid FLOAT")
		}
		if d.policy.preserveWholeNumbers && math.Abs(v) >= 1<<24 && !jsonWholeNumberPreserved(first.Raw, v) {
			return fmt.Errorf("whole number cannot be represented exactly as FLOAT; use VARCHAR or an exact integer schema")
		}
		if dst != nil {
			dst.SetFloat32(row, float32(v))
		}
		return nil
	case types.Double:
		if first.Kind != TokenNumber {
			return fmt.Errorf("expected DOUBLE")
		}
		v, err := strconv.ParseFloat(string(first.Raw), 64)
		if err != nil || math.IsInf(v, 0) {
			return fmt.Errorf("invalid DOUBLE")
		}
		if d.policy.preserveWholeNumbers && math.Abs(v) >= 1<<53 && !jsonWholeNumberPreserved(first.Raw, v) {
			return fmt.Errorf("whole number cannot be represented exactly as DOUBLE; use VARCHAR or an exact integer schema")
		}
		if dst != nil {
			dst.SetFloat64(row, v)
		}
		return nil
	case types.Varchar:
		if d.policy.strictSchema && first.Kind != TokenString {
			return fmt.Errorf("expected VARCHAR string")
		}
		var raw []byte
		switch first.Kind {
		case TokenString:
			decoded, err := d.decodedString(first.Raw)
			if err != nil {
				return err
			}
			raw = decoded
		case TokenNumber, TokenTrue, TokenFalse:
			raw = first.Raw
		case TokenLBrace, TokenLBracket:
			start := first.Start
			if err := SkipValue(t, first); err != nil {
				return err
			}
			raw = t.input[start:t.Position()]
		default:
			return fmt.Errorf("cannot coerce token %d to VARCHAR", first.Kind)
		}
		if dst != nil {
			return dst.SetStringBytes(row, raw)
		}
		return nil
	case types.Struct:
		if dst == nil {
			return fmt.Errorf("json: validation-only requires a scalar type")
		}
		if first.Kind != TokenLBrace {
			return fmt.Errorf("expected STRUCT")
		}
		dst.SetValid(row)
		children := dst.Children()
		key, err := t.Next()
		if err != nil {
			return err
		}
		if key.Kind == TokenRBrace {
			return nil
		}
		seen := make([]bool, len(typ.Fields))
		for {
			if key.Kind != TokenString {
				return fmt.Errorf("expected struct key")
			}
			idx, err := d.findField(key.Raw, typ.Fields)
			if err != nil {
				return err
			}
			colon, err := t.Next()
			if err != nil {
				return err
			}
			if colon.Kind != TokenColon {
				return fmt.Errorf("expected colon")
			}
			value, err := t.Next()
			if err != nil {
				return err
			}
			if idx >= 0 {
				if seen[idx] {
					return fmt.Errorf("duplicate struct field")
				}
				seen[idx] = true
				if depth >= maxJSONDepth {
					return fmt.Errorf("json: nesting too deep")
				}
				if plan.children[idx].selected {
					if err := d.decodeValue(t, value, typ.Fields[idx].Type, plan.children[idx], children[idx], row, depth+1); err != nil {
						return err
					}
				} else if err := SkipValue(t, value); err != nil {
					return err
				}
			} else if err := SkipValue(t, value); err != nil {
				return err
			}
			sep, err := t.Next()
			if err != nil {
				return err
			}
			if sep.Kind == TokenRBrace {
				return nil
			}
			if sep.Kind != TokenComma {
				return fmt.Errorf("expected comma or }")
			}
			key, err = t.Next()
			if err != nil {
				return err
			}
		}
	case types.List:
		if dst == nil {
			return fmt.Errorf("json: validation-only requires a scalar type")
		}
		if first.Kind != TokenLBracket {
			return fmt.Errorf("expected LIST")
		}
		dst.SetValid(row)
		child := dst.Children()[0]
		cp := plan.children[0]
		start := cp.next
		next, err := t.Next()
		if err != nil {
			return err
		}
		if next.Kind == TokenRBracket {
			dst.SetListEntry(row, vector.ListEntry{Offset: uint32(start)})
			return nil
		}
		for {
			idx := cp.next
			if idx >= cp.count {
				return fmt.Errorf("json: LIST count mismatch")
			}
			if err := d.decodeValue(t, next, *typ.Child, cp, child, idx, depth); err != nil {
				return err
			}
			cp.next++
			sep, err := t.Next()
			if err != nil {
				return err
			}
			if sep.Kind == TokenRBracket {
				dst.SetListEntry(row, vector.ListEntry{Offset: uint32(start), Length: uint32(cp.next - start)})
				return nil
			}
			if sep.Kind != TokenComma {
				return fmt.Errorf("expected comma or ]")
			}
			next, err = t.Next()
			if err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("unsupported type %d", typ.ID)
	}
}
func ensureEOF(t *Tokenizer) error {
	tok, err := t.Next()
	if err != nil {
		return err
	}
	if tok.Kind != TokenEOF {
		return fmt.Errorf("json: trailing token")
	}
	return nil
}
func parseInt64(raw []byte) (int64, error) {
	if len(raw) == 0 {
		return 0, fmt.Errorf("empty")
	}
	neg := false
	i := 0
	if raw[0] == '-' {
		neg = true
		i++
		if i == len(raw) {
			return 0, fmt.Errorf("invalid")
		}
	}
	var n uint64
	limit := uint64(math.MaxInt64)
	if neg {
		limit++
	}
	for ; i < len(raw); i++ {
		b := raw[i]
		if b < '0' || b > '9' {
			return 0, fmt.Errorf("not integer")
		}
		d := uint64(b - '0')
		if n > (limit-d)/10 {
			return 0, fmt.Errorf("overflow")
		}
		n = n*10 + d
	}
	if neg {
		if n == uint64(math.MaxInt64)+1 {
			return math.MinInt64, nil
		}
		return -int64(n), nil
	}
	return int64(n), nil
}
