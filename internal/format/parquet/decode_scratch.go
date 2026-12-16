package parquet

import (
	"errors"

	"github.com/steamwo/fssql/internal/core/memory"
)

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
		if errors.Is(err, memory.ErrLimitExceeded) && c.readWindow != nil {
			c.releaseReadWindow()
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
