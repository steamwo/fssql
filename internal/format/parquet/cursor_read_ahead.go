package parquet

import (
	"context"
	"errors"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/format/scan"
)

const maxColumnReadWindow = int64(256 << 10)

// Only the first predicate column is necessarily consumed in full. Other
// columns may skip rows, so keep their existing selective read policy.
func (s *RowGroupScanner) configureScanReadAhead(parallel bool) {
	for i, reader := range s.readers {
		r, ok := reader.(*scalarColumnReader)
		if !ok {
			continue
		}
		c := r.cursor
		if c.uri.Scheme != "s3" || !c.identity.Stable() || c.meta.crypto != nil {
			continue
		}
		if len(s.filters) != 0 {
			if i != s.filters[0].column {
				continue
			}
			if !c.mustReadEveryPage(s.filters) {
				c.filterReadAhead = c.index == nil && c.leaf.Logical.ID == types.Varchar && !c.leaf.Logical.IsBlob()
				continue
			}
		}
		c.scanReadAhead = true
		if i < 16 && c.leaf.Logical.ID == types.Varchar {
			if free := c.scope.Available(); free < 0 || free >= 32<<20 {
				c.stringCache = vector.NewStringVectorCache(c.scope, c.bm, c.leaf.Logical)
			}
		}
		// Overlap at most two large column streams per scanner. Smaller
		// columns keep their synchronous, budget-sensitive windows.
		if parallel && c.end-c.offset > copyReadWindow && len(s.prefetch) < 2 {
			s.prefetch = append(s.prefetch, c)
		}
	}
}

// pageStatisticsTruth cannot exclude floating-point pages by min/max (NaNs).
// With no NULLs, its only other source of rejection is also ruled out.
func (c *ColumnCursor) mustReadEveryPage(filters []scanBatchFilter) bool {
	if c.index != nil || (c.leaf.Logical.ID != types.Float && c.leaf.Logical.ID != types.Double) {
		return false
	}
	st := c.meta.Statistics
	if c.leaf.MaxDef != 0 && (st == nil || st.NullCount == nil || *st.NullCount != 0) {
		return false
	}
	for _, filter := range filters {
		if filter.column == filters[0].column && (filter.source.Op == scan.IsNull || filter.source.Op == scan.IsNotNull) {
			return false
		}
	}
	return true
}

func (c *ColumnCursor) reclaimScanWindow() bool {
	reclaimed := c.readWindow != nil
	c.releaseReadWindow()
	if c.scanReadAhead && c.copyPrefetch != nil {
		c.copyPrefetch.close()
		c.copyPrefetch = nil
		reclaimed = true
	}
	return reclaimed
}

// Without an index, keep probing headers until two data pages in this
// chunk have been accepted. A single rejection disables speculation for
// the rest of the chunk. Never bypass the per-page statistics decision.
func (c *ColumnCursor) denseFilterRead() bool {
	return c.filterReadAhead && c.pageOrdinal >= 2 && c.metrics.PagesSkipped == 0
}

func (c *ColumnCursor) windowSize() int64 {
	size := maxColumnReadWindow
	free := c.scope.Available()
	if (c.scanReadAhead || c.denseFilterRead()) && c.consumed > 0 {
		size = copyReadWindow
		if free >= 0 {
			size = min(size, max(maxColumnReadWindow, free/32))
		}
	}
	if free >= 0 {
		size = min(size, free/8)
	}
	return size
}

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
	size := min(c.windowSize(), c.end-c.offset)
	if c.pruning {
		// The index gives the exact extent of this accepted page. The
		// next page still needs its own predicate decision.
		pos, _, ok := c.indexedPageAtRow()
		if !ok || c.index.pages[pos].offset != c.offset || c.cachedHeaderLen > 0 && c.cachedHeaderAt == c.offset {
			return nil
		}
		size = min(size, int64(c.index.pages[pos].size))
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

// Sparse predicate cursors look ahead by at most one narrow header probe.
// Indexed pruning needs no next-header read.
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
		size := min(c.windowSize(), c.end-offset)
		if c.pruning && !c.denseFilterRead() {
			extra := int64(0)
			if c.index == nil || len(c.index.pages) == 0 {
				extra = min(initialPageHeaderProbe, c.end-offset-length)
			}
			size = min(size, length+extra)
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
