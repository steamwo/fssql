package gosql

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	exportpkg "github.com/steamwo/fssql/internal/export"
	"github.com/steamwo/fssql/internal/format/parquet"
	"github.com/steamwo/fssql/internal/storage/remote/s3/s3test"
	"github.com/steamwo/fssql/test/parquetcheck"
)

// TestRollingParquetCopy 验证单次源扫描、精确切分、空结果、加密及已提交清单统计
func TestRollingParquetCopy(t *testing.T) {
	for _, algorithm := range []string{"", ParquetAES128GCM, ParquetAES256GCM} {
		encrypted := algorithm != ""
		for _, count := range []int{0, 12, 13} {
			t.Run(fmt.Sprintf("algorithm=%s/rows=%d", algorithm, count), func(t *testing.T) {
				root := t.TempDir()
				keyBytes := 16
				if algorithm == ParquetAES256GCM {
					keyBytes = 32
				}
				key := bytes.Repeat([]byte{9}, keyBytes)
				opens := 0
				source := encryptionRows(count, false)
				open := source.Open
				source.Open = func(ctx context.Context) (BatchReader, error) { opens++; return open(ctx) }
				config := Config{Workers: 1, MemoryLimitBytes: 8 << 20, TableFunctions: []TableFunction{source}, LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir(),
					ParquetKeys: func(context.Context, string, string) ([]byte, error) { return key, nil }}
				db, err := Open(config)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				directory, _ := FileURI(root)
				options := CopyOptions{Format: CopyFormatParquet, ParquetRowGroupRows: 3, ParquetRowGroupsPerFile: 2}
				if encrypted {
					options.Encryption = &ParquetEncryptionOptions{Algorithm: algorithm, KeyID: "rolling-key"}
				}
				result, err := db.CopyTo(context.Background(), "SELECT * FROM encryption_rows()", directory, options)
				if err != nil || result.Rows != int64(count) || opens != 1 || db.MemoryUsed() != 0 {
					t.Fatalf("result=%+v err=%v opens=%d memory=%d", result, err, opens, db.MemoryUsed())
				}
				wantFiles := max(1, (count+5)/6)
				if len(result.Files) != wantFiles || result.ManifestURI == "" {
					t.Fatalf("rolling result=%+v wantFiles=%d", result, wantFiles)
				}
				manifestData, err := os.ReadFile(filepath.Join(root, "manifest.json"))
				if err != nil {
					t.Fatal(err)
				}
				var manifest exportpkg.Manifest
				if err := json.Unmarshal(manifestData, &manifest); err != nil || manifest.ExportState != exportpkg.ExportStateCommitted || len(manifest.FileStates) != wantFiles {
					t.Fatalf("manifest=%+v err=%v", manifest, err)
				}
				var totalBytes int64
				offset := 0
				for index, file := range result.Files {
					entry := manifest.FileStates[index]
					data, err := os.ReadFile(filepath.Join(root, entry.Path))
					if err != nil {
						t.Fatal(err)
					}
					sum := sha256.Sum256(data)
					wantRows := min(6, count-offset)
					if file.Rows != int64(wantRows) || entry.Rows != file.Rows || file.Bytes != int64(len(data)) || file.Checksum != hex.EncodeToString(sum[:]) || entry.Checksum != file.Checksum {
						t.Fatalf("file=%+v entry=%+v wantRows=%d", file, entry, wantRows)
					}
					if encrypted {
						decoded := parquetcheck.Encrypted(t, data, key, "rolling-key", 1)
						if decoded.Groups > 2 || len(decoded.Values) != wantRows {
							t.Fatalf("groups=%d rows=%d", decoded.Groups, len(decoded.Values))
						}
						for row, values := range decoded.Values {
							id, note := encryptionValue(offset + row)
							if !reflect.DeepEqual(values, []any{id, note}) {
								t.Fatalf("row %d: %v want %v/%v", offset+row, values, id, note)
							}
						}
					} else {
						footer := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
						meta, err := parquet.DecodeFileMetaData(data[len(data)-8-footer : len(data)-8])
						if err != nil || meta.NumRows != int64(wantRows) || len(meta.RowGroups) > 2 {
							t.Fatalf("metadata=%+v err=%v", meta, err)
						}
					}
					offset += wantRows
					totalBytes += file.Bytes
				}
				if offset != count || totalBytes != result.Bytes {
					t.Fatalf("rows=%d bytes=%d result=%+v", offset, totalBytes, result)
				}
				if _, err := db.CopyTo(context.Background(), "SELECT * FROM encryption_rows()", directory, options); !errors.Is(err, ErrCommitConflict) || opens != 1 {
					t.Fatalf("conflict=%v source opens=%d", err, opens)
				}
			})
		}
	}
}

// TestRollingParquetSQLAndS3 验证 DuckDB 风格选项和原生 S3 多文件发布
func TestRollingParquetSQLAndS3(t *testing.T) {
	server := s3test.New()
	defer server.Close()
	config := s3ExportConfig(t, server)
	db, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sql := "COPY (SELECT id FROM range(13) AS t(id)) TO 's3://bucket/data//set%3F/' (FORMAT PARQUET, ROW_GROUP_SIZE 3, ROW_GROUP_SIZE_BYTES 128, ROW_GROUPS_PER_FILE 2)"
	if err := db.Exec(context.Background(), sql); err != nil {
		t.Fatal(err)
	}
	object, ok := server.Object("/bucket/data//set?/manifest.json")
	if !ok {
		t.Fatal("missing committed S3 manifest")
	}
	var manifest exportpkg.Manifest
	if err := json.Unmarshal(object.Data, &manifest); err != nil || len(manifest.FileStates) != 3 || manifest.ExportState != exportpkg.ExportStateCommitted {
		t.Fatalf("manifest=%+v err=%v", manifest, err)
	}
	var rows int64
	for _, entry := range manifest.FileStates {
		part, ok := server.Object("/bucket/data//set?/" + entry.Path)
		if !ok || int64(len(part.Data)) != entry.Size {
			t.Fatalf("missing S3 part: %+v", entry)
		}
		rows += entry.Rows
	}
	if rows != 13 || db.MemoryUsed() != 0 {
		t.Fatalf("rows=%d memory=%d", rows, db.MemoryUsed())
	}
	if recovered, err := db.RecoverExport(context.Background(), manifest.JobID); err != nil || recovered.Destination != "s3://bucket/data//set%3F/manifest.json" {
		t.Fatalf("recover exact S3 prefix: %+v err=%v", recovered, err)
	}
}

// TestRollingParquetFailure 验证源失败不会发布清单，未完成文件被清理且完成文件有作业记录
func TestRollingParquetFailure(t *testing.T) {
	root, manifests := t.TempDir(), t.TempDir()
	db, err := Open(Config{Workers: 1, TableFunctions: []TableFunction{encryptionRows(13, true)}, LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: manifests})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	directory, _ := FileURI(root)
	result, err := db.CopyTo(context.Background(), "SELECT * FROM encryption_rows()", directory, CopyOptions{Format: CopyFormatParquet, ParquetRowGroupRows: 3, ParquetRowGroupsPerFile: 2})
	var jobError *ExportJobError
	if err == nil || !errors.As(err, &jobError) || !reflect.DeepEqual(result, ExportResult{}) || db.MemoryUsed() != 0 {
		t.Fatalf("result=%+v err=%v memory=%d", result, err, db.MemoryUsed())
	}
	if _, err := os.Stat(filepath.Join(root, "manifest.json")); !os.IsNotExist(err) {
		t.Fatalf("failed query published a manifest: %v", err)
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 2 {
		t.Fatalf("expected two completed parts and no incomplete file: %v err=%v", entries, err)
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "part-"+jobError.JobID+"-") || !strings.HasSuffix(entry.Name(), ".parquet") {
			t.Fatalf("untracked residual: %s", entry.Name())
		}
	}
	if _, err := db.RecoverExport(context.Background(), jobError.JobID); !errors.Is(err, ErrExportNotRecoverable) {
		t.Fatalf("failed input became recoverable: %v", err)
	}
}
