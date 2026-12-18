package aggregate

import (
	"bytes"
	"context"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
)

const (
	maxSmallDistinctKeys  = 8
	maxSmallDistinctBytes = 64
)

// consumeSmallFlatDistinct feeds just the first occurrence of each byte-identical
// short text key to the existing equality/hash code. This is only for single-key,
// zero-state DISTINCT (also the inner stage of COUNT(DISTINCT)). No state is
// changed while probing, so a wider domain can safely take the usual path.
// Once the query has seen a wider domain, do not probe subsequent batches.
func (a *HashAggregate) consumeSmallFlatDistinct(ctx context.Context, input *vector.DataChunk) (bool, error) {
	if len(a.specs) != 0 || len(input.Columns) != 1 || input.Cardinality < 2*maxSmallDistinctKeys || a.GroupCount() > maxSmallDistinctKeys {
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
				continue nextRow
			}
		}
		if count == len(first) {
			return false, nil
		}
		keys[count], valid[count], first[count] = value, nonNull, row
		count++
	}
	var groups [maxSmallDistinctKeys]int
	return true, a.resolveDictionaryGroups(ctx, key, first[:count], groups[:count])
}
