package parquet

import (
	"context"
	"errors"

	"github.com/steamwo/fssql/internal/core/memory"
)

// plainPageView 仅在页头读取已带回完整明文 V1 页时借用窗口，跨界、加密和压缩页仍独立解码。
func (c *ColumnCursor) plainPageView(ctx context.Context, offset int64, header PageHeader) []byte {
	if !c.scanReadAhead || header.Type != PageData ||
		c.meta.crypto != nil || c.meta.Codec != CodecUncompressed || header.CompressedPageSize <= 0 ||
		header.CompressedPageSize != header.UncompressedPageSize || ctx.Err() != nil {
		return nil
	}
	p := c.copyPrefetch
	size := int64(header.CompressedPageSize)
	if p == nil {
		// 同步窗口仅转交列块的最后一页，此后无需回看或保留下一页的页头。
		if size == c.end-offset {
			if data := c.windowBytes(offset); int64(len(data)) == size {
				return data[:size:size]
			}
		}
		return nil
	}
	if p.active == nil || p.ctx.Err() != nil {
		return nil
	}
	data := p.active.Bytes()
	start := offset - p.at
	if start < 0 || start > int64(len(data))-size {
		return nil
	}
	return data[start : start+size : start+size]
}

// readDataPageBody 返回 V1 的完整解码数据或 V2 的原始页体；V2 的层级流必须保留在解压范围之外。
func (c *ColumnCursor) readDataPageBody(ctx context.Context, offset int64, header PageHeader) (*memory.Buffer, error) {
	if header.Type != PageData {
		return c.readDecodedPageBody(ctx, offset, header)
	}
	expected := int(header.UncompressedPageSize)
	// 仅在预取或同步窗口已覆盖页体时直读，避免改变其他扫描的预读策略。
	if c.meta.crypto == nil && c.meta.Codec == CodecUncompressed && expected > 0 &&
		header.CompressedPageSize == header.UncompressedPageSize {
		window := c.windowBytes(offset)
		if c.copyPrefetch != nil || len(window) >= expected {
			return c.readPlainWindow(ctx, offset, expected, window)
		}
	}
	body, err := c.readDecodedPageBody(ctx, offset, header)
	if err != nil {
		return nil, err
	}
	defer body.Release()
	return c.decompressPage(c.meta.Codec, c.pagePayload(body, header), expected)
}

// readPlainWindow 将未压缩页直接读入独占的解码缓冲，不把窗口借用传给页面状态。
func (c *ColumnCursor) readPlainWindow(ctx context.Context, offset int64, size int, window []byte) (*memory.Buffer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.decodeScratch == nil || c.decodeScratch.Len() != size {
		c.releaseDecodeScratch()
		return c.readRange(ctx, offset, int64(size), memory.TagParquetDecode)
	}
	out := c.decodeScratch
	c.decodeScratch = nil
	if c.copyPrefetch == nil {
		copy(out.Bytes(), window[:size])
		return out, nil
	}
	err := c.copyPrefetch.readInto(ctx, offset, out.Bytes())
	if err == nil {
		return out, nil
	}
	out.Release()
	if !errors.Is(err, memory.ErrLimitExceeded) {
		return nil, err
	}
	// 跨窗口读取可能只写入了前缀，释放预取队列后从页首重新读取。
	c.copyPrefetch.close()
	c.copyPrefetch = nil
	return c.readRange(ctx, offset, int64(size), memory.TagParquetDecode)
}

func (c *ColumnCursor) releaseDecodeScratch() {
	if c.decodeScratch != nil {
		c.decodeScratch.Release()
		c.decodeScratch = nil
	}
}

// Reuse only exact-size pages. Keeping a larger allocation for a smaller page
// would change its live memory requirement and can break tight-budget scans.
// No vector aliases decoded pages: scalar and nested readers copy values out.
func (c *ColumnCursor) decompressPage(codec CompressionCodec, src []byte, expected int) (*memory.Buffer, error) {
	if c.decodeScratch == nil || c.decodeScratch.Len() != expected {
		c.releaseDecodeScratch()
		out, err := DecompressManaged(c.scope, c.bm, codec, src, expected)
		if errors.Is(err, memory.ErrLimitExceeded) && c.reclaimScanWindow() {
			return DecompressManaged(c.scope, c.bm, codec, src, expected)
		}
		return out, err
	}
	out := c.decodeScratch
	c.decodeScratch = nil
	if err := decompressInto(codec, out.Bytes(), src); err != nil {
		out.Release()
		return nil, err
	}
	return out, nil
}
