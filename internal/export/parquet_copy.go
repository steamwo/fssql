package export

import (
	"context"
	"errors"
	"math"

	"github.com/steamwo/fssql/internal/format/parquet"
)

// copyCompressedFile changes only page encryption and the resulting offsets.
// The original schema, encodings, statistics and compression remain intact.
func (w *ParquetWriter) copyCompressedFile(ctx context.Context, source *parquet.CompressedFile) error {
	if w.opts.Encryption == nil || w.started || w.totalRows != 0 {
		return errors.New("export: compressed page copy requires a fresh encrypted writer")
	}
	w.releaseRowGroup()
	meta := source.Metadata
	// Account for the retained footer, including variable-length statistics.
	encoded, err := parquet.EncodeEncryptedFileMetaData(meta)
	if err != nil {
		return err
	}
	if err := w.metadataReservation.Resize(int64(len(encoded)) + int64(len(meta.RowGroups))*(256+int64(len(w.schema))*320)); err != nil {
		return err
	}
	if err := w.ensureStarted(ctx); err != nil {
		return err
	}
	pages := &parquetPageWorkspace{scope: w.scope, bm: w.bm}
	defer pages.release()
	for groupIndex, original := range meta.RowGroups {
		ordinal, err := parquetRowGroupOrdinal(true, groupIndex)
		if err != nil {
			return err
		}
		start := w.offset
		group := parquet.RowGroup{NumRows: original.NumRows, Ordinal: ordinal, FileOffset: &start, Columns: make([]parquet.ColumnChunk, len(original.Columns))}
		var compressed int64
		for col, originalChunk := range original.Columns {
			m := *originalChunk.MetaData
			chunkStart := w.offset
			m.TotalCompressedSize, m.TotalUncompressedSize = 0, 0
			m.DictionaryPageOffset, m.IndexPageOffset = nil, nil
			page := 0
			err := source.VisitColumn(ctx, groupIndex, col, func(h parquet.PageHeader, body []byte) error {
				dictionary := h.Type == parquet.PageDictionary
				if !dictionary && page > math.MaxInt16 {
					return errors.New("export: copied Parquet page ordinal exceeds int16")
				}
				headerModule, bodyModule := parquetModuleDataPageHeader, parquetModuleDataPage
				pageOrdinal := int16(page)
				if dictionary {
					offset := w.offset
					m.DictionaryPageOffset = &offset
					headerModule, bodyModule = parquetModuleDictionaryPageHeader, parquetModuleDictionaryPage
					pageOrdinal = -1
				} else if page == 0 {
					m.DataPageOffset = w.offset
				}
				size, err := parquetEncryptedFrameSize(len(body))
				if err != nil {
					return err
				}
				if size > math.MaxInt32 {
					return errors.New("export: copied encrypted page exceeds int32 size")
				}
				h.CompressedPageSize = int32(size)
				// Encryption authenticates the body; its plaintext CRC no longer
				// describes the on-disk ciphertext.
				h.CRC = nil
				header, err := parquet.EncodePageHeader(h)
				if err != nil {
					return err
				}
				frame, err := pages.encrypt(w, header, headerModule, *ordinal, int16(col), pageOrdinal)
				if err != nil {
					return err
				}
				headerSize := len(frame)
				if err := w.writeBytes(ctx, frame); err != nil {
					return err
				}
				frame, err = pages.encrypt(w, body, bodyModule, *ordinal, int16(col), pageOrdinal)
				if err != nil {
					return err
				}
				if err := w.writeBytes(ctx, frame); err != nil {
					return err
				}
				m.TotalCompressedSize += int64(headerSize + len(frame))
				m.TotalUncompressedSize += int64(headerSize) + int64(h.UncompressedPageSize)
				if !dictionary {
					page++
				}
				pages.releaseFrame()
				return nil
			})
			if err != nil {
				return err
			}
			group.Columns[col] = parquet.ColumnChunk{FileOffset: chunkStart, MetaData: &m}
			group.TotalByteSize += m.TotalUncompressedSize
			compressed += m.TotalCompressedSize
		}
		group.TotalCompressedSize = &compressed
		w.rowGroups = append(w.rowGroups, group)
	}
	w.totalRows = meta.NumRows
	meta.RowGroups = w.rowGroups
	w.copiedMetadata = &meta
	return nil
}
