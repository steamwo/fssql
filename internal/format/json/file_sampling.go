package json

import (
	"context"
	"errors"
	"fmt"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/storage/fileset"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

const (
	maxSampleFiles = 4
	maxProbeFiles  = 8 // Empty arrays and blank text may not contribute rows.
)

type sourceSampleOptions struct {
	bytes, maxBytes int64
	rows            int
	frame           func([]byte, bool, int) ([][]byte, error)
}

func frameNDJSONSample(input []byte, final bool, rows int) ([][]byte, error) {
	input, _ = trimNDJSONUTF8BOM(input)
	records, _, err := FrameNDJSON(input, final, rows)
	if err == nil && len(records) == 0 && !final {
		err = errJSONNeedMoreData
	}
	return records, err
}

func inferFileSetRecords(ctx context.Context, reg *vfs.Registry, files []fileset.FileSnapshot, scope *memory.Scope, bm *memory.BufferManager, opts sourceSampleOptions) (InferredSchema, int, error) {
	if opts.bytes <= 0 {
		opts.bytes = defaultJSONSampleBytes
	}
	if opts.maxBytes <= 0 {
		opts.maxBytes = defaultJSONMaxBytes
	}
	if opts.rows <= 0 {
		opts.rows = defaultJSONMaxRows
	}
	var root inferredNode
	nonempty := 0
	for _, file := range files {
		if file.Size < 0 {
			return InferredSchema{}, 0, fmt.Errorf("json: unknown sample size for %s", file.URI)
		}
		if file.Size > 0 {
			nonempty++
		}
	}
	fileLimit := min(nonempty, maxSampleFiles, opts.rows)
	// Across shards the entire sample, including retries, is bounded. A
	// single input retains its original bounded-largest-prefix behavior.
	bytesLeft := opts.maxBytes
	contributed, probes, rows := 0, 0, 0
	var incomplete error
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return InferredSchema{}, 0, err
		}
		if file.Size == 0 {
			continue
		}
		if contributed >= fileLimit || probes >= maxProbeFiles || rows >= opts.rows || bytesLeft <= 0 {
			break
		}
		probes++
		rowLimit := max(1, (opts.rows-rows)/(fileLimit-contributed))
		sample, count, err := inferFilePrefix(ctx, reg, file, scope, bm, opts, rowLimit, nonempty > 1, &bytesLeft)
		if err != nil {
			sampleErr := fmt.Errorf("json: sample %s: %w", file.URI, err)
			if nonempty > 1 && errors.Is(err, errJSONNeedMoreData) {
				// An incomplete bounded sample is not a data-format error.
				// Another shard can supply the schema also used for this file.
				incomplete = sampleErr
				continue
			}
			return InferredSchema{}, 0, sampleErr
		}
		if count == 0 {
			continue
		}
		root = mergeNode(root, sample)
		rows += count
		contributed++
	}
	if root.id != types.Struct || len(root.fields) == 0 {
		if incomplete != nil {
			return InferredSchema{}, 0, fmt.Errorf("json: no fields found in bounded source sample; provide explicit columns: %w", incomplete)
		}
		return InferredSchema{}, 0, fmt.Errorf("json: no fields found in bounded source sample; provide explicit columns")
	}
	return InferredSchema{Fields: nodeLogical(root).Fields, SampleRows: rows}, contributed, nil
}

func inferFilePrefix(ctx context.Context, reg *vfs.Registry, file fileset.FileSnapshot, scope *memory.Scope, bm *memory.BufferManager, opts sourceSampleOptions, rows int, accountTotal bool, bytesLeft *int64) (inferredNode, int, error) {
	caps, err := reg.EffectiveCapabilities(ctx, file.URI)
	if err != nil {
		return inferredNode{}, 0, err
	}
	if !caps.Has(vfs.RandomRead) {
		return inferredNode{}, 0, fmt.Errorf("schema inference requires RandomRead")
	}
	driver, err := reg.DriverFor(file.URI)
	if err != nil {
		return inferredNode{}, 0, err
	}
	capBytes := min(file.Size, opts.maxBytes)
	if accountTotal {
		capBytes = min(capBytes, *bytesLeft)
	}
	length := min(opts.bytes, capBytes)
	for length > 0 {
		result, err := vfs.ReadInputRange(ctx, driver.ReadRange, vfs.RangeRequest{
			URI: file.URI, Offset: 0, Length: length, Expected: &file.Identity, Tag: memory.TagReadAhead,
		}, scope, bm)
		if err != nil {
			return inferredNode{}, 0, err
		}
		if accountTotal {
			*bytesLeft -= length
		}
		records, err := opts.frame(result.Buffer.Bytes(), length == file.Size, rows)
		if err == nil {
			node, inferErr := inferRecordsNode(records, inferredNode{})
			result.Buffer.Release()
			return node, len(records), inferErr
		}
		result.Buffer.Release()
		if !errors.Is(err, errJSONNeedMoreData) || length >= capBytes {
			return inferredNode{}, 0, err
		}
		if accountTotal {
			capBytes = min(capBytes, *bytesLeft)
		}
		// Avoid overflow when a caller supplies a very large byte budget.
		next := capBytes
		if length <= capBytes/2 {
			next = length * 2
		}
		if next <= length {
			return inferredNode{}, 0, err
		}
		length = next
	}
	return inferredNode{}, 0, errJSONNeedMoreData
}
