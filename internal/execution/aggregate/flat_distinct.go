package aggregate

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/semantics"
)

const (
	maxSmallDistinctKeys  = 8
	maxSmallDistinctBytes = 64
)

// consumeSmallFlatDistinct feeds just the first occurrence of each byte-identical
// short text key to the existing equality/hash code. Single-key DISTINCT and
// GROUP BY with COUNT(*) use the same bounded histogram. No state is
// changed while probing, so a wider domain can safely take the usual path.
// Once the query has seen a wider domain, do not probe subsequent batches.
func (a *HashAggregate) consumeSmallFlatDistinct(ctx context.Context, input *vector.DataChunk) (bool, error) {
	if len(a.specs) > 1 || len(a.specs) == 1 && a.specs[0].Spec.Kind != CountStar {
		return false, nil
	}
	if len(input.Columns) != 1 || input.Cardinality < 2*maxSmallDistinctKeys || a.GroupCount() > maxSmallDistinctKeys {
		return false, nil
	}
	key := input.Columns[0]
	if key.Kind != vector.Flat || key.Type.ID != types.Varchar || key.Type.IsBlob() || input.Cardinality > key.Count() {
		return false, nil
	}
	view, ok := key.BorrowBytes()
	if !ok {
		return false, nil
	}
	var keys [maxSmallDistinctKeys][]byte
	var valid [maxSmallDistinctKeys]bool
	var first [maxSmallDistinctKeys]int
	var counts [maxSmallDistinctKeys]uint64
	count := 0
nextRow:
	for row := 0; row < input.Cardinality; row++ {
		if row&255 == 0 {
			if err := ctx.Err(); err != nil {
				return true, err
			}
		}
		value, nonNull := view.Value(row)
		if len(value) > maxSmallDistinctBytes {
			return false, nil
		}
		for i := 0; i < count; i++ {
			if nonNull == valid[i] && bytes.Equal(value, keys[i]) {
				counts[i]++
				continue nextRow
			}
		}
		if count == len(first) {
			return false, nil
		}
		keys[count], valid[count], first[count] = value, nonNull, row
		counts[count] = 1
		count++
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	// For at most eight keys, look up the original rows directly. This avoids
	// constructing a temporary dictionary and a batch encoder for each chunk.
	for i, row := range first[:count] {
		hash := semantics.HashNull()
		if valid[i] {
			hash = semantics.HashBytes(keys[i])
		}
		group, err := a.findOrInsert(input, row, hash)
		if err != nil {
			return true, err
		}
		if len(a.specs) == 1 {
			st := a.state(group, 0)
			binary.LittleEndian.PutUint64(st[8:], binary.LittleEndian.Uint64(st[8:])+counts[i])
			st[0] = 1
		}
	}
	return true, nil
}

// Probe borrowed bytes directly. Only a new group needs an owned row.
// This path has one VARCHAR group column and no aggregate state.
func (a *HashAggregate) insertTextKey(key []byte, valid bool, hash uint64) error {
	hash = normalizeGroupHash(hash)
	mask := a.table.capacity - 1
	for probe := 0; probe < a.table.capacity; probe++ {
		slot := (groupHome(hash) + probe) & mask
		stored := binary.LittleEndian.Uint64(a.table.hashes[slot*8:])
		if stored == 0 {
			break
		}
		if stored != hash {
			continue
		}
		index := binary.LittleEndian.Uint32(a.table.rows[slot*4:])
		data, present, err := a.groupLayout.ColumnData(a.groups.Row(int(index)), 0)
		if err != nil {
			return err
		}
		if present == valid && bytes.Equal(data, key) {
			return nil
		}
	}
	if err := a.table.prepareInsert(); err != nil {
		return err
	}
	width := a.groupLayout.FixedWidth
	if len(key) > math.MaxInt-width || uint64(len(key)) > math.MaxUint32 {
		return errors.New("aggregate text key too large")
	}
	if err := a.ensureScratch(width + len(key)); err != nil {
		return err
	}
	row := a.scratchData[:width+len(key)]
	clear(row[:width])
	if valid {
		desc := row[a.groupLayout.Columns[0].Offset:]
		binary.LittleEndian.PutUint32(desc, uint32(width))
		binary.LittleEndian.PutUint32(desc[4:], uint32(len(key)))
		copy(row[width:], key)
	} else {
		row[0] = 1
	}
	index := a.groups.Count()
	if err := a.groups.AppendEncodedRow(row); err != nil {
		return err
	}
	a.table.insertKnown(hash, index)
	return nil
}

func (a *HashAggregate) consumeTextDistinct(ctx context.Context, input *vector.DataChunk) (bool, error) {
	if len(a.specs) != 0 || len(input.Columns) != 1 || input.Columns[0].Kind != vector.Flat ||
		input.Columns[0].Type.ID != types.Varchar || !input.Columns[0].Type.Same(a.groupLayout.Columns[0].Type) {
		return false, nil
	}
	view, ok := input.Columns[0].BorrowBytes()
	if !ok || input.Cardinality > input.Columns[0].Count() {
		return false, nil
	}
	for i := 0; i < input.Cardinality; i++ {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return true, err
			}
		}
		key, valid := view.Value(i)
		hash := semantics.HashNull()
		if valid {
			hash = semantics.HashBytes(key)
		}
		if err := a.insertTextKey(key, valid, hash); err != nil {
			return true, err
		}
	}
	return true, nil
}
