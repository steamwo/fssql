package gosql

import (
	"context"
	"errors"

	"github.com/steamwo/fssql/internal/session"
)

// ParquetKeyResolver resolves one export key from request context and public key identity.
// Implementations should return exactly 16 bytes for AES-128-GCM or 32 bytes for AES-256-GCM.
type ParquetKeyResolver func(context.Context, string, string) ([]byte, error)

// ParquetReadKeyResolver resolves a footer key by the ID stored in the file.
// AES_GCM_V1 stores no key size, so the resolver selects the key by ID.
type ParquetReadKeyResolver func(ctx context.Context, keyID string) ([]byte, error)

type CopyFormat string

const (
	CopyFormatCSV     CopyFormat = "csv"
	CopyFormatJSON    CopyFormat = "json"
	CopyFormatNDJSON  CopyFormat = "ndjson"
	CopyFormatParquet CopyFormat = "parquet"
)

const (
	ParquetAES128GCM = "AES-128-GCM"
	ParquetAES256GCM = "AES-256-GCM"
)

// ParquetEncryptionOptions enables encrypted-footer Parquet Modular Encryption.
type ParquetEncryptionOptions struct {
	Algorithm string
	KeyID     string
}

// CopyOptions configures DB.CopyTo. Compression is whole-file for text formats,
// and the internal page codec (identity/snappy) for Parquet. Empty Compression
// defaults to snappy for Parquet and identity for text formats.
type CopyOptions struct {
	// PublishMode defaults to strict. Strict never downgrades automatically.
	PublishMode CopyPublishMode
	Format      CopyFormat
	Compression string
	// ParquetRowGroupRows 为零时默认以 122880 行和 16 MiB 逻辑载荷为目标
	// 仅适用于 Parquet；加密文件最多包含 32768 个行组
	ParquetRowGroupRows int
	// ParquetRowGroupBytes 是逻辑载荷软目标，零且未指定行数时默认 16 MiB
	ParquetRowGroupBytes int64
	// ParquetRowGroupsPerFile 为正时将 destination 视为目录，按行组滚动并提交 manifest.json
	// 零保持单文件输出；加密文件的该值不得超过 32768
	ParquetRowGroupsPerFile int
	// ParquetPageRows defaults to min(512, row-group rows) when zero.
	// It must not exceed the effective row-group size; only valid for Parquet.
	ParquetPageRows int
	// ForceQuote quotes every non-NULL CSV field, including column names.
	ForceQuote bool
	// DuckDBCompatible uses DuckDB BLOB and UTC timestamp text in CSV output.
	// The default preserves the original native CSV representation.
	DuckDBCompatible bool
	// Header defaults to true for CSV, matching SQL COPY.
	Header     *bool
	Delimiter  byte
	Quote      byte
	Encryption *ParquetEncryptionOptions
}

// ExportResult is returned only after the final output object has been committed.
type ExportResult struct {
	JobID   string
	Rows    int64
	Bytes   int64
	Columns []Column
	// ManifestURI 是滚动输出成功提交的清单地址，单文件输出为空
	ManifestURI string
	// Files 是已提交清单中的文件列表，单文件输出为空
	Files []ExportFile
}

// ExportFile 描述滚动数据集中一个已完成的文件
type ExportFile struct {
	// URI 是文件的完整 VFS 地址
	URI string
	// Rows 是文件行数
	Rows int64
	// Bytes 是文件物理字节数
	Bytes int64
	// Checksum 是文件完整字节的 SHA-256
	Checksum string
}

// CopyTo binds query once and sends its native chunks through the same Export/VFS
// atomic commit path used by SQL COPY. Failure returns a zero result.
func (db *DB) CopyTo(ctx context.Context, querySQL, destination string, options CopyOptions) (ExportResult, error) {
	return db.CopyToWithArgs(ctx, querySQL, destination, options)
}

// CopyToWithArgs binds value parameters in the source query before exporting it.
func (db *DB) CopyToWithArgs(ctx context.Context, querySQL, destination string, options CopyOptions, args ...any) (ExportResult, error) {
	q, prepared, columns, err := db.prepareWithArgs(ctx, querySQL, args)
	if err != nil {
		return ExportResult{}, err
	}
	header := true
	if options.Header != nil {
		header = *options.Header
	}
	request := session.CopyRequest{
		PublishMode:             string(options.PublishMode),
		Destination:             destination,
		Format:                  string(options.Format),
		Compression:             options.Compression,
		ParquetRowGroupRows:     options.ParquetRowGroupRows,
		ParquetRowGroupBytes:    options.ParquetRowGroupBytes,
		ParquetRowGroupsPerFile: options.ParquetRowGroupsPerFile,
		ParquetPageRows:         options.ParquetPageRows,
		Header:                  header,
		Delimiter:               options.Delimiter,
		Quote:                   options.Quote,
		ForceQuote:              options.ForceQuote,
		DuckDBCompatible:        options.DuckDBCompatible,
	}
	if options.Encryption != nil {
		request.EncryptionAlgorithm = options.Encryption.Algorithm
		request.KeyID = options.Encryption.KeyID
	}
	result, runErr := db.engine.CopyToPrepared(q, prepared, request, querySQL)
	closeErr := q.Close()
	if err := errors.Join(runErr, closeErr); err != nil {
		return ExportResult{}, err
	}
	out := ExportResult{JobID: result.JobID, Rows: result.Rows, Bytes: result.Bytes, Columns: append([]Column(nil), columns...), ManifestURI: result.ManifestURI}
	for _, file := range result.Files {
		out.Files = append(out.Files, ExportFile{URI: file.URI, Rows: file.Rows, Bytes: file.Bytes, Checksum: file.Checksum})
	}
	return out, nil
}
