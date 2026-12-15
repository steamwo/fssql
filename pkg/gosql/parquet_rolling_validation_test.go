package gosql

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/storage/remote/s3/s3test"
	"github.com/steamwo/fssql/test/parquetcheck"
)

// TestRollingParquetInvalidOptions 验证格式、加密上限及别名冲突在写出或解析密钥前失败
func TestRollingParquetInvalidOptions(t *testing.T) {
	root := t.TempDir()
	keys := 0
	db, err := Open(Config{LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir(),
		ParquetKeys: func(context.Context, string, string) ([]byte, error) { keys++; return bytes.Repeat([]byte{1}, 16), nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	destination, _ := FileURI(filepath.Join(root, "invalid.parquet"))
	for _, options := range []CopyOptions{
		{Format: CopyFormatCSV, ParquetRowGroupsPerFile: 1},
		{Format: CopyFormatParquet, ParquetRowGroupsPerFile: -1},
		{Format: CopyFormatParquet, ParquetRowGroupBytes: -1},
		{Format: CopyFormatParquet, ParquetRowGroupsPerFile: 32769, Encryption: &ParquetEncryptionOptions{Algorithm: ParquetAES128GCM, KeyID: "invalid"}},
	} {
		result, err := db.CopyTo(context.Background(), "SELECT 1 AS id", destination, options)
		if err == nil || !reflect.DeepEqual(result, ExportResult{}) || keys != 0 || db.MemoryUsed() != 0 {
			t.Fatalf("options=%+v result=%+v err=%v keys=%d memory=%d", options, result, err, keys, db.MemoryUsed())
		}
	}
	for _, options := range []string{
		"FORMAT CSV, ROW_GROUPS_PER_FILE 1",
		"FORMAT PARQUET, ROW_GROUP_SIZE 3, PARQUET_ROW_GROUP_ROWS 4",
		"FORMAT PARQUET, ROW_GROUP_SIZE_BYTES 128, PARQUET_ROW_GROUP_BYTES 128",
		"FORMAT PARQUET, ROW_GROUP_SIZE_BYTES -1",
	} {
		sql := "COPY (SELECT 1 AS id) TO '" + strings.ReplaceAll(destination, "'", "''") + "' (" + options + ")"
		if err := db.Exec(context.Background(), sql); err == nil || db.MemoryUsed() != 0 {
			t.Fatalf("options=%s err=%v memory=%d", options, err, db.MemoryUsed())
		}
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		t.Fatalf("invalid options left output: %v err=%v", entries, err)
	}
}

// TestRollingParquetCancellation 验证已经写完部分文件后取消，不提交清单且释放当前 writer
func TestRollingParquetCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	source := encryptionRows(600, false)
	open := source.Open
	source.Open = func(ctx context.Context) (BatchReader, error) {
		reader, err := open(ctx)
		if err != nil {
			return nil, err
		}
		calls := 0
		return &batchReaderFunc{next: func(ctx context.Context, writer BatchWriter) (int, error) {
			calls++
			if calls == 2 {
				cancel()
				return 0, ctx.Err()
			}
			return reader.Next(ctx, writer)
		}}, nil
	}
	root := t.TempDir()
	db, err := Open(Config{Workers: 1, TableFunctions: []TableFunction{source}, LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	directory, _ := FileURI(root)
	result, err := db.CopyTo(ctx, "SELECT * FROM encryption_rows()", directory, CopyOptions{Format: CopyFormatParquet, ParquetRowGroupRows: 128, ParquetRowGroupsPerFile: 1})
	if !errors.Is(err, context.Canceled) || !reflect.DeepEqual(result, ExportResult{}) || db.MemoryUsed() != 0 {
		t.Fatalf("result=%+v err=%v memory=%d", result, err, db.MemoryUsed())
	}
	if _, err := os.Stat(filepath.Join(root, "manifest.json")); !os.IsNotExist(err) {
		t.Fatal("cancelled query published a manifest")
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 2 {
		t.Fatalf("cancelled query left incomplete output: %v err=%v", entries, err)
	}
}

// TestRollingParquetS3Encryption 验证 S3 加密分片可独立解密，恢复时不需要源查询或密钥
func TestRollingParquetS3Encryption(t *testing.T) {
	server := s3test.New()
	defer server.Close()
	config := s3ExportConfig(t, server)
	config.TableFunctions = []TableFunction{encryptionRows(13, false)}
	key := bytes.Repeat([]byte{7}, 32)
	config.ParquetKeys = func(context.Context, string, string) ([]byte, error) { return key, nil }
	db, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	result, err := db.CopyTo(context.Background(), "SELECT * FROM encryption_rows()", "s3://bucket/encrypted", CopyOptions{Format: CopyFormatParquet, ParquetRowGroupRows: 128, ParquetRowGroupBytes: 128, ParquetRowGroupsPerFile: 2,
		Encryption: &ParquetEncryptionOptions{Algorithm: ParquetAES256GCM, KeyID: "s3-key"}})
	if err != nil || result.Rows != 13 || len(result.Files) < 2 || db.MemoryUsed() != 0 {
		t.Fatalf("result=%+v err=%v memory=%d", result, err, db.MemoryUsed())
	}
	offset := 0
	for _, file := range result.Files {
		object, ok := server.Object(strings.TrimPrefix(file.URI, "s3:/"))
		if !ok {
			t.Fatalf("missing encrypted object %s", file.URI)
		}
		decoded := parquetcheck.Encrypted(t, object.Data, key, "s3-key", 1)
		if decoded.Groups > 2 || int64(len(decoded.Values)) != file.Rows {
			t.Fatalf("groups=%d rows=%d file=%+v", decoded.Groups, len(decoded.Values), file)
		}
		for row, values := range decoded.Values {
			id, note := encryptionValue(offset + row)
			if !reflect.DeepEqual(values, []any{id, note}) {
				t.Fatalf("row %d: %v", offset+row, values)
			}
		}
		offset += len(decoded.Values)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if offset != 13 {
		t.Fatalf("byte-triggered rolling wrote %d rows", offset)
	}
	config.ParquetKeys, config.TableFunctions = nil, nil
	db, err = Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.RecoverExport(context.Background(), result.JobID); err != nil || db.MemoryUsed() != 0 {
		t.Fatalf("recover=%v memory=%d", err, db.MemoryUsed())
	}
}

// TestPlainParquetManyPages 验证普通 Parquet 大行组不会误用加密页序号限制
func TestPlainParquetManyPages(t *testing.T) {
	root := t.TempDir()
	db, err := Open(Config{LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	uri, _ := FileURI(filepath.Join(root, "pages.parquet"))
	result, err := db.CopyTo(context.Background(), "SELECT id FROM range(32769) AS t(id)", uri, CopyOptions{Format: CopyFormatParquet, ParquetRowGroupRows: 32769, ParquetPageRows: 1})
	if err != nil || result.Rows != 32769 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	got := int64(0)
	_, err = db.QueryChunks(context.Background(), "SELECT CAST(sum(id) AS BIGINT) FROM read_parquet('"+strings.ReplaceAll(uri, "'", "''")+"')", func(chunk *Chunk) error {
		value, valid, err := chunk.Int64(0, 0)
		if err != nil || !valid {
			return fmt.Errorf("sum validity=%v err=%v", valid, err)
		}
		got = value
		return nil
	})
	if err != nil || got != 536887296 || db.MemoryUsed() != 0 {
		t.Fatalf("sum=%d err=%v memory=%d", got, err, db.MemoryUsed())
	}
}
