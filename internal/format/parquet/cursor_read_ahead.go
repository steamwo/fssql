package parquet

import (
	"context"
	"errors"

	"github.com/steamwo/fssql/internal/core/memory"
)

const maxColumnReadWindow = int64(256 << 10)

func (c *ColumnCursor) releaseReadWindow() {
	if c.readWindow != nil {
		c.readWindow.Release()
		c.readWindow = nil
	}
}

func (c *ColumnCursor) windowBytes(offset int64) []byte {
	if c.readWindow == nil || offset < c.windowAt || offset-c.windowAt >= int64(c.readWindow.Len()) {
		return nil
	}
	return c.readWindow.Bytes()[int(offset-c.windowAt):]
}

// A sequential S3 read already needs the next page. Include its header in
// the same GET, but never start a speculative window while skipping rows.
func (c *ColumnCursor) startSequentialWindow(ctx context.Context) error {
	if c.copyPrefetch != nil {
		return nil
	}
	if c.uri.Scheme != "s3" || c.offset >= c.end || len(c.windowBytes(c.offset)) >= int(initialPageHeaderProbe) {
		return nil
	}
	size := min(maxColumnReadWindow, c.end-c.offset)
	if c.pruning {
		// The index gives the exact extent of this accepted page. The
		// next page still needs its own predicate decision.
		pos, _, ok := c.indexedPageAtRow()
		if !ok || c.index.pages[pos].offset != c.offset || c.cachedHeaderLen > 0 && c.cachedHeaderAt == c.offset {
			return nil
		}
		size = min(size, int64(c.index.pages[pos].size))
	}
	if available := c.scope.Available(); available >= 0 {
		size = min(size, available/8)
	}
	if size <= int64(len(c.windowBytes(c.offset))) || size < min(initialPageHeaderProbe, c.end-c.offset) {
		return nil
	}
	b, err := c.readRange(ctx, c.offset, size, memory.TagParquetRange)
	if errors.Is(err, memory.ErrLimitExceeded) {
		return nil
	}
	if err != nil {
		return err
	}
	c.readWindow, c.windowAt = b, c.offset
	return nil
}

// Predicate cursors look ahead by at most one narrow header probe;
// indexed pruning needs no next-header read.
// Windows are synchronous, column-bounded and use at most 1/8 of the currently
// available shared budget, leaving room for page copies, decoding and output.
func (c *ColumnCursor) readPageBody(ctx context.Context, offset, length int64) (*memory.Buffer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if offset < 0 || length < 0 || offset > c.end || length > c.end-offset {
		return nil, errors.New("parquet: page body exceeds column chunk bounds")
	}
	if c.copyPrefetch != nil {
		return c.readRange(ctx, offset, length, memory.TagParquetCompressed)
	}
	if int64(len(c.windowBytes(offset))) >= length {
		return c.readRange(ctx, offset, length, memory.TagParquetCompressed)
	}
	if length > 0 {
		size := min(maxColumnReadWindow, c.end-offset)
		if c.pruning {
			extra := int64(0)
			if c.index == nil || len(c.index.pages) == 0 {
				extra = min(initialPageHeaderProbe, c.end-offset-length)
			}
			size = min(size, length+extra)
		}
		if available := c.scope.Available(); available >= 0 {
			size = min(size, available/8)
		}
		if size > length {
			buffer, err := c.readRange(ctx, offset, size, memory.TagParquetRange)
			if err != nil && !errors.Is(err, memory.ErrLimitExceeded) {
				return nil, err
			}
			if err == nil {
				c.readWindow, c.windowAt = buffer, offset
			}
		}
	}
	return c.readRange(ctx, offset, length, memory.TagParquetCompressed)
}
