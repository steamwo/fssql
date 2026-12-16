package parquet

import (
	"context"
	"errors"
	"hash/crc32"
	"math"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/fileset"
)

// CompressedFile retains one frozen, flat, plaintext file for page-level COPY.
// Page bodies are borrowed only for the duration of VisitColumn's callback.
type CompressedFile struct {
	Metadata FileMetaData
	binder   *SourceBinder
	file     fileset.FileSnapshot
	schema   *SchemaTree
}

func (s *RuntimeSource) CompressedFile() *CompressedFile { return s.compressedFile }

func compressedFile(binding SourceBinding, binder *SourceBinder) *CompressedFile {
	if binding.MatchedFiles() != 1 || len(binding.partitionFields) != 0 || len(binding.metadata) != 1 {
		return nil
	}
	bound := binding.metadata[0]
	tree, meta := bound.Footer.Schema, bound.Footer.Metadata
	if tree == nil || tree.Root == nil || len(tree.Leaves) != len(tree.Root.Children) || len(tree.Leaves) > math.MaxInt16+1 || len(meta.RowGroups) > math.MaxInt16+1 {
		return nil
	}
	for _, leaf := range tree.Leaves {
		if len(leaf.Path) != 1 || leaf.MaxRep != 0 {
			return nil
		}
	}
	if _, err := exactMetadataRows(meta); err != nil {
		return nil
	}
	for _, group := range meta.RowGroups {
		if group.NumRows <= 0 || len(group.Columns) != len(tree.Leaves) {
			return nil
		}
		for col, chunk := range group.Columns {
			m := chunk.MetaData
			if chunk.FilePath != "" || chunk.usesFooterKey || m == nil || m.crypto != nil || m.NumValues != group.NumRows ||
				m.IndexPageOffset != nil || len(m.PathInSchema) != 1 || m.PathInSchema[0] != tree.Leaves[col].Name {
				return nil
			}
			start := m.DataPageOffset
			if m.DictionaryPageOffset != nil {
				if *m.DictionaryPageOffset >= m.DataPageOffset {
					return nil
				}
				start = *m.DictionaryPageOffset
			}
			if start < 4 || m.DataPageOffset >= bound.Footer.MetadataOffset || start > bound.Footer.MetadataOffset || m.TotalCompressedSize <= 0 || m.TotalCompressedSize > bound.Footer.MetadataOffset-start {
				return nil
			}
		}
	}
	return &CompressedFile{Metadata: meta, binder: binder, file: bound.File, schema: tree}
}

// VisitColumn shares the cursor's bounded Range windows with normal scans,
// validating page framing without decompressing values.
func (f *CompressedFile) VisitColumn(ctx context.Context, group, col int, visit func(PageHeader, []byte) error) error {
	driver, err := f.binder.registry.DriverFor(f.file.URI)
	if err != nil {
		return err
	}
	m := f.Metadata.RowGroups[group].Columns[col].MetaData
	c, err := NewColumnCursor(driver, f.file.URI, f.file.Identity, m, f.schema.Leaves[col], f.binder.scope, f.binder.bm)
	if err != nil {
		return err
	}
	defer c.Close()
	c.startCopyPrefetch(ctx)
	var values int64
	dictionary, data := false, false
	for c.offset < c.end {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.startSequentialWindow(ctx); err != nil {
			return err
		}
		h, size, err := c.readPageHeader(ctx)
		if err != nil {
			return err
		}
		switch h.Type {
		case PageDictionary:
			if dictionary || data || m.DictionaryPageOffset == nil || c.offset != *m.DictionaryPageOffset || h.Dictionary.NumValues < 0 || h.Dictionary.Encoding != EncodingPlain {
				return errors.New("parquet: invalid copied dictionary page")
			}
			dictionary = true
		case PageData, PageDataV2:
			if !data && c.offset != m.DataPageOffset {
				return errors.New("parquet: copied data page offset mismatch")
			}
			var count int64
			var encoding Encoding
			if h.Type == PageData {
				count, encoding = int64(h.Data.NumValues), h.Data.Encoding
			} else {
				v := h.DataV2
				count, encoding = int64(v.NumValues), v.Encoding
				levels := int64(v.DefinitionLevelsByteLength) + int64(v.RepetitionLevelsByteLength)
				if v.NumNulls < 0 || v.NumNulls > v.NumValues || v.NumRows != v.NumValues || v.DefinitionLevelsByteLength < 0 || v.RepetitionLevelsByteLength < 0 || levels > int64(h.CompressedPageSize) || levels > int64(h.UncompressedPageSize) {
					return errors.New("parquet: invalid copied data v2 page")
				}
			}
			if count < 0 || count > m.NumValues-values ||
				((encoding == EncodingPlainDictionary || encoding == EncodingRLEDictionary) && !dictionary) {
				return errors.New("parquet: invalid copied data page count")
			}
			values += count
			data = true
		default:
			return errors.New("parquet: unsupported copied page type")
		}
		bodyAt, bodySize := c.offset+int64(size), int64(h.CompressedPageSize)
		var payload []byte
		if bodySize == 0 {
			payload = []byte{}
		}
		if c.copyPrefetch != nil && bodySize > 0 {
			cached, e := c.copyPrefetch.bytes(bodyAt)
			if e == nil && int64(len(cached)) >= bodySize {
				payload = cached[:bodySize]
			}
			if e != nil && !errors.Is(e, memory.ErrLimitExceeded) {
				return e
			}
			if errors.Is(e, memory.ErrLimitExceeded) {
				c.copyPrefetch.close()
				c.copyPrefetch = nil
			}
		}
		var body *memory.Buffer
		if payload == nil {
			body, err = c.readPageBody(ctx, bodyAt, bodySize)
			if err == nil {
				payload = body.Bytes()[:int(h.CompressedPageSize)]
			}
		}
		if err != nil {
			return err
		}
		// Optional read-ahead must leave room for the visitor's encrypted frame,
		// including geometric capacity and a large page header. Evict it before
		// the callback rather than turning a formerly fitting page into a failure.
		if c.copyPrefetch != nil && c.scope.Available() >= 0 && c.scope.Available() < 2*bodySize+2*maxPageHeaderProbe {
			if body == nil && bodySize > 0 {
				body = c.copyPrefetch.takeOwner(bodyAt)
			}
			c.copyPrefetch.close()
			c.copyPrefetch = nil
		}
		if h.CRC != nil && uint32(*h.CRC) != crc32.ChecksumIEEE(payload) {
			if body != nil {
				body.Release()
			}
			return errors.New("parquet: copied page checksum mismatch")
		}
		err = visit(h, payload)
		if body != nil {
			body.Release()
		}
		if err != nil {
			return err
		}
		c.offset += int64(size) + int64(h.CompressedPageSize)
	}
	if values != m.NumValues || dictionary != (m.DictionaryPageOffset != nil) {
		return errors.New("parquet: copied column page counts differ from metadata")
	}
	return nil
}
