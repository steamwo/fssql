package json

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/storage/fileset"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

const defaultJSONRuntimeRangeBytes int64 = 1 << 20

// JSONRuntimeSourceConfig 描述 Stable read_json runtime source；Pattern/Fingerprint 必须来自 Statement 已绑定 ScanSpec。
type JSONRuntimeSourceConfig struct {
	Binder              *JSONBinder // Binder 必须与 SQL Bind/InspectSource 共用真实 JSONBinder。
	Pattern             string      // Pattern 是 Stable read_json 的 source literal。
	ExpectedFingerprint string      // ExpectedFingerprint 是 Statement 冻结的 DatasetFingerprint。
	RangeBytes          int64       // RangeBytes 仅控制串行 RandomRead 粒度；0 使用默认值。
	Projection          []int       // Frozen top-level column indices; omitted columns remain typed NULLs.
	CountOnly           bool        // Aggregate adapter; strict validation need not retain decoded payloads.
}

type jsonRuntimeMode uint8

const (
	jsonRuntimeUnknown jsonRuntimeMode = iota
	jsonRuntimeValues
	jsonRuntimeArray
)

// jsonRuntimeFrameState 保存单个文件的 top-level framing 状态；它不保存 payload 数据。
type jsonRuntimeFrameState struct {
	mode             jsonRuntimeMode // mode 区分 whitespace values 与 object array。
	arrayExpectValue bool            // arrayExpectValue 表示 array 当前应读取 object/结束括号。
	arrayDone        bool            // Only whitespace may follow the final bracket.
	arrayAfterComma  bool            // A closing bracket after a comma is invalid.
	prefixChecked    bool            // UTF-8 BOM is allowed only at the file start.
}

// JSONRuntimeSource 串行扫描 frozen ScanSet 中的普通 JSON 文件。
// Advanced structural parallelism 仍是 Experimental，因此多 worker 对 Next 的调用由 mu 串行化。
type JSONRuntimeSource struct {
	mu        sync.Mutex             // mu 保护文件游标、carry、framing state 与 Close。
	registry  *vfs.Registry          // registry 是统一 VFS/capability 入口。
	binding   JSONBinding            // binding 保存 frozen ScanSet 与 typed schema。
	scope     *memory.Scope          // scope 约束 carry/range/decode managed memory。
	bm        *memory.BufferManager  // bm 分配 managed carry。
	files     []fileset.FileSnapshot // files 是 binding ScanSet 的不可变快照副本。
	rangeSize int64                  // rangeSize 是每次 RandomRead 最大字节数。

	fileIndex            int                   // fileIndex 是当前文件序号。
	fileReady            bool                  // fileReady 表示当前文件 capability 已验证。
	offset               int64                 // offset 是当前文件下一次未读取的 byte offset。
	carry                *memory.Buffer        // carry 保存尚未完成 framing 的 managed bytes。
	carryStart, carryEnd int                   // Live window; Buffer.Len remains fully accounted capacity.
	frame                jsonRuntimeFrameState // frame 保存当前文件结构状态。

	terminalErr error // terminalErr 固化不可恢复 parse/read/decode 错误。
	closed      bool  // closed 防止终态后继续读取。
	projection  ProjectedPathSet
	countOnly   bool
	batch       recordBatchDecoder
}

// NewJSONRuntimeSource 重新走真实 bounded JSON Bind，验证 frozen fingerprint 后建立串行 range source。
func NewJSONRuntimeSource(ctx context.Context, cfg JSONRuntimeSourceConfig) (*JSONRuntimeSource, error) {
	if cfg.Binder == nil {
		return nil, fmt.Errorf("json: runtime source requires JSONBinder")
	}
	if cfg.Pattern == "" || cfg.ExpectedFingerprint == "" {
		return nil, fmt.Errorf("json: runtime source requires pattern and expected fingerprint")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	binding, err := cfg.Binder.BindStatement(ctx, cfg.Pattern)
	if err != nil {
		return nil, err
	}
	if binding.Fingerprint() != cfg.ExpectedFingerprint {
		return nil, fmt.Errorf("json: source snapshot changed: planned=%q runtime=%q", cfg.ExpectedFingerprint, binding.Fingerprint())
	}
	files := binding.ScanSet().Files()
	if len(files) == 0 {
		return nil, fmt.Errorf("json: runtime binding has no files")
	}
	var projection ProjectedPathSet
	fields := binding.Schema().Fields
	for _, index := range cfg.Projection {
		if index < 0 || index >= len(fields) {
			return nil, fmt.Errorf("json: projection index %d out of range", index)
		}
		projection.paths = append(projection.paths, []string{fields[index].Name})
	}
	rangeSize := cfg.RangeBytes
	if rangeSize <= 0 {
		rangeSize = defaultJSONRuntimeRangeBytes
	}
	return &JSONRuntimeSource{
		registry:   cfg.Binder.registry,
		binding:    binding,
		scope:      cfg.Binder.scope,
		bm:         cfg.Binder.bm,
		files:      files,
		rangeSize:  rangeSize,
		projection: projection,
		countOnly:  cfg.CountOnly,
	}, nil
}

// Next 输出至多一个 Vector batch；跨 range object 使用 managed carry 按需增长，不做 whole-file fallback。
func (s *JSONRuntimeSource) Next(ctx context.Context) (*vector.DataChunk, bool, error) {
	if s == nil {
		return nil, false, fmt.Errorf("json: nil runtime source")
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false, fmt.Errorf("json: runtime source is closed")
	}
	if s.terminalErr != nil {
		return nil, false, s.terminalErr
	}

	for {
		if err := ctx.Err(); err != nil {
			return nil, false, s.failLocked(err)
		}
		if s.fileIndex >= len(s.files) {
			return nil, false, nil
		}
		if s.files[s.fileIndex].Size == 0 {
			s.finishFileLocked()
			continue
		}
		if err := s.ensureFileLocked(ctx); err != nil {
			return nil, false, s.failLocked(err)
		}

		file := s.files[s.fileIndex]
		final := s.offset >= file.Size
		data := []byte(nil)
		if s.carry != nil {
			data = s.carry.Bytes()[s.carryStart:s.carryEnd]
		}
		records, consumed, done, needMore, err := frameRuntimeJSONInto(s.batch.records[:0], data, final, vector.DefaultVectorSize, &s.frame)
		if err != nil {
			clear(records)
			return nil, false, s.failLocked(fmt.Errorf("json: read %s: %w", file.URI, err))
		}
		if len(records) > 0 {
			// records 是 carry 的 slice views；DecodeRecords 完成前不能 compact/release carry。
			chunk, decodeErr := s.batch.decode(records, s.binding.schema.Fields, s.projection, s.scope, s.bm, recordDecodePolicy{
				preserveWholeNumbers: !s.binding.explicit || s.binding.strictSchema,
				strictSchema:         s.binding.strictSchema,
				validateOnly:         s.countOnly && s.binding.strictSchema,
			})
			clear(records)
			s.batch.records = records[:0]
			if decodeErr != nil {
				return nil, false, s.failLocked(fmt.Errorf("json: decode %s: %w", file.URI, decodeErr))
			}
			if compactErr := s.consumeLocked(consumed); compactErr != nil {
				chunk.Release()
				return nil, false, s.failLocked(compactErr)
			}
			if done {
				s.finishFileLocked()
			}
			return chunk, true, nil
		}
		if consumed > 0 {
			if err := s.consumeLocked(consumed); err != nil {
				return nil, false, s.failLocked(err)
			}
		}
		if done {
			s.finishFileLocked()
			continue
		}
		if !needMore {
			return nil, false, s.failLocked(fmt.Errorf("json: runtime framer made no progress"))
		}
		s.batch.close() // Do not hold decoder reservations while growing carry.
		read, err := s.readMoreLocked(ctx)
		if err != nil {
			return nil, false, s.failLocked(err)
		}
		if !read {
			// 下一轮以 final=true 再跑 framer，由统一语义产生 truncated/empty 错误。
			continue
		}
	}
}

// ensureFileLocked 验证当前文件仍可通过 RandomRead 访问；调用方必须持有 mu。
func (s *JSONRuntimeSource) ensureFileLocked(ctx context.Context) error {
	if s.fileReady {
		return nil
	}
	file := s.files[s.fileIndex]
	if file.Size < 0 {
		return fmt.Errorf("json: unknown runtime file size for %s", file.URI.String())
	}
	caps, err := s.registry.EffectiveCapabilities(ctx, file.URI)
	if err != nil {
		return err
	}
	if !caps.Has(vfs.RandomRead) {
		return fmt.Errorf("json: runtime scan requires RandomRead for %s", file.URI.String())
	}
	s.fileReady = true
	return nil
}

// readMoreLocked 读取当前文件下一段 frozen object bytes 并追加到 managed carry；调用方必须持有 mu。
func (s *JSONRuntimeSource) readMoreLocked(ctx context.Context) (bool, error) {
	file := s.files[s.fileIndex]
	if s.offset >= file.Size {
		return false, nil
	}
	length := s.rangeSize
	if remain := file.Size - s.offset; length > remain {
		length = remain
	}
	driver, err := s.registry.DriverFor(file.URI)
	if err != nil {
		return false, err
	}
	request := vfs.RangeRequest{
		URI: file.URI, Offset: s.offset, Length: length, Expected: &file.Identity, Tag: memory.TagReadAhead,
	}
	result, err := vfs.ReadInputRange(ctx, driver.ReadRange, request, s.scope, s.bm)
	if errors.Is(err, memory.ErrLimitExceeded) && s.carry != nil {
		// Reclaim optional retained capacity before retrying admission. I/O and
		// identity errors are never retried, and incomplete records stay alive.
		remaining := s.carryEnd - s.carryStart
		copy(s.carry.Bytes(), s.carry.Bytes()[s.carryStart:s.carryEnd])
		s.carryStart, s.carryEnd = 0, remaining
		if remaining == 0 {
			s.carry.Release()
			s.carry = nil
		} else if shrinkErr := s.carry.Resize(remaining, nil); shrinkErr != nil {
			return false, shrinkErr
		}
		result, err = vfs.ReadInputRange(ctx, driver.ReadRange, request, s.scope, s.bm)
	}
	if err != nil {
		return false, err
	}
	part := result.Buffer.Bytes()
	if len(part) != int(length) {
		result.Buffer.Release()
		return false, fmt.Errorf("json: runtime range returned %d bytes, want %d", len(part), length)
	}
	if s.carry == nil {
		// Move the owned range into carry instead of copying the entire range.
		s.carry, s.carryStart, s.carryEnd = result.Buffer, 0, len(part)
	} else {
		defer result.Buffer.Release()
		remaining := s.carryEnd - s.carryStart
		copy(s.carry.Bytes(), s.carry.Bytes()[s.carryStart:s.carryEnd])
		s.carryStart, s.carryEnd = 0, remaining
		need := remaining + len(part)
		if need > s.carry.Len() {
			capacity := max(need, s.carry.Len()*2)
			resizeErr := s.carry.Resize(capacity, nil)
			if errors.Is(resizeErr, memory.ErrLimitExceeded) && capacity != need {
				resizeErr = s.carry.Resize(need, nil)
			}
			if resizeErr != nil {
				return false, resizeErr
			}
		}
		copy(s.carry.Bytes()[remaining:], part)
		s.carryEnd = need
	}
	s.offset += length
	return true, nil
}

// consumeLocked 移除已完成 framing 的前缀；调用方必须持有 mu。
func (s *JSONRuntimeSource) consumeLocked(consumed int) error {
	if consumed == 0 {
		return nil
	}
	if s.carry == nil || consumed < 0 || consumed > s.carryEnd-s.carryStart {
		return fmt.Errorf("json: invalid consumed byte count %d", consumed)
	}
	s.carryStart += consumed
	if s.carryStart == s.carryEnd {
		s.carryStart, s.carryEnd = 0, 0
	}
	return nil
}

// finishFileLocked 完成当前文件并释放 framing carry；调用方必须持有 mu。
func (s *JSONRuntimeSource) finishFileLocked() {
	s.batch.close()
	if s.carry != nil {
		s.carry.Release()
		s.carry = nil
	}
	s.carryStart, s.carryEnd = 0, 0
	s.fileIndex++
	s.fileReady = false
	s.offset = 0
	s.frame = jsonRuntimeFrameState{}
}

// failLocked 固化不可恢复错误；调用方必须持有 mu。
func (s *JSONRuntimeSource) failLocked(err error) error {
	s.batch.close()
	if err == nil {
		err = fmt.Errorf("json: runtime source failed")
	}
	if s.terminalErr == nil {
		s.terminalErr = err
	}
	return s.terminalErr
}

// Close 释放 carry ownership；可重复调用。Pipeline 会在所有 worker 退出后调用。
func (s *JSONRuntimeSource) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	if s.carry != nil {
		s.carry.Release()
		s.carry = nil
	}
	s.batch.close()
	s.closed = true
	return nil
}

// frameRuntimeJSON 在当前 managed carry 上增量提取完整 object records。
// consumed 只覆盖可安全丢弃的结构前缀/完整 record；不完整 object bytes 必须留在 carry。
func frameRuntimeJSON(data []byte, final bool, maxRecords int, state *jsonRuntimeFrameState) (records [][]byte, consumed int, done bool, needMore bool, err error) {
	return frameRuntimeJSONInto(nil, data, final, maxRecords, state)
}

func frameRuntimeJSONInto(dst [][]byte, data []byte, final bool, maxRecords int, state *jsonRuntimeFrameState) (records [][]byte, consumed int, done bool, needMore bool, err error) {
	records = dst
	if state == nil {
		return nil, 0, false, false, fmt.Errorf("json: nil runtime framing state")
	}
	if maxRecords <= 0 {
		maxRecords = vector.DefaultVectorSize
	}
	pos := 0
	if !state.prefixChecked {
		bom := []byte{0xef, 0xbb, 0xbf}
		if !final && len(data) < len(bom) && bytes.HasPrefix(bom, data) {
			return nil, 0, false, true, nil
		}
		state.prefixChecked = true
		if bytes.HasPrefix(data, bom) {
			pos = len(bom)
		}
	}
	if state.mode == jsonRuntimeUnknown {
		pos = skipJSONSpace(data, pos)
		consumed = pos
		if pos >= len(data) {
			if final {
				return nil, consumed, true, false, nil
			}
			return nil, consumed, false, true, nil
		}
		switch data[pos] {
		case '[':
			state.mode = jsonRuntimeArray
			state.arrayExpectValue = true
			pos++
			consumed = pos
		case '{':
			state.mode = jsonRuntimeValues
		default:
			return nil, consumed, false, false, fmt.Errorf("json: top-level values must be objects or an object array")
		}
	}

	for {
		switch state.mode {
		case jsonRuntimeValues:
			pos = skipJSONSpace(data, pos)
			consumed = pos
			if pos >= len(data) {
				if final {
					return records, consumed, true, false, nil
				}
				return records, consumed, false, true, nil
			}
			if data[pos] != '{' {
				return records, consumed, false, false, fmt.Errorf("json: top-level values must be objects")
			}
			end, complete, scanErr := scanJSONValueEnd(data, pos)
			if scanErr != nil {
				return records, consumed, false, false, scanErr
			}
			if !complete {
				if final {
					return records, consumed, false, false, fmt.Errorf("json: truncated top-level object")
				}
				return records, consumed, false, true, nil
			}
			records = append(records, data[pos:end])
			pos = end
			consumed = pos
			if len(records) >= maxRecords {
				return records, consumed, false, false, nil
			}

		case jsonRuntimeArray:
			if state.arrayDone {
				pos = skipJSONSpace(data, pos)
				consumed = pos
				if pos < len(data) {
					return records, consumed, false, false, fmt.Errorf("json: trailing data after top-level array")
				}
				if final {
					return records, consumed, true, false, nil
				}
				return records, consumed, false, true, nil
			}
			if state.arrayExpectValue {
				pos = skipJSONSpace(data, pos)
				consumed = pos
				if pos >= len(data) {
					if final {
						return records, consumed, false, false, fmt.Errorf("json: unterminated top-level array")
					}
					return records, consumed, false, true, nil
				}
				if data[pos] == ']' {
					if state.arrayAfterComma {
						return records, consumed, false, false, fmt.Errorf("json: trailing comma in top-level array")
					}
					state.arrayDone = true
					pos++
					consumed = pos
					continue
				}
				if data[pos] != '{' {
					return records, consumed, false, false, fmt.Errorf("json: top-level array elements must be objects")
				}
				end, complete, scanErr := scanJSONValueEnd(data, pos)
				if scanErr != nil {
					return records, consumed, false, false, scanErr
				}
				if !complete {
					if final {
						return records, consumed, false, false, fmt.Errorf("json: truncated top-level array element")
					}
					return records, consumed, false, true, nil
				}
				records = append(records, data[pos:end])
				state.arrayExpectValue = false
				pos = end
				consumed = pos
				if len(records) >= maxRecords {
					return records, consumed, false, false, nil
				}
				continue
			}

			pos = skipJSONSpace(data, pos)
			consumed = pos
			if pos >= len(data) {
				if final {
					return records, consumed, false, false, fmt.Errorf("json: unterminated top-level array")
				}
				return records, consumed, false, true, nil
			}
			switch data[pos] {
			case ',':
				state.arrayExpectValue = true
				state.arrayAfterComma = true
				pos++
				consumed = pos
			case ']':
				state.arrayDone = true
				pos++
				consumed = pos
			default:
				return records, consumed, false, false, fmt.Errorf("json: expected comma or ] after array element")
			}

		default:
			return records, consumed, false, false, fmt.Errorf("json: invalid runtime framing mode %d", state.mode)
		}
	}
}
