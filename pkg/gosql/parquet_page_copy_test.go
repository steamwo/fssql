package gosql

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/format/parquet"
	"github.com/steamwo/fssql/internal/storage/local"
	"github.com/steamwo/fssql/test/parquetcheck"
)

func TestEncryptedParquetReusesCompressedPages(t *testing.T) {
	for _, algorithm := range []string{ParquetAES128GCM, ParquetAES256GCM} {
		for _, codec := range []string{"identity", "snappy"} {
			for _, count := range []int{0, 1401} {
				t.Run(fmt.Sprintf("%s/%s/%d", algorithm, codec, count), func(t *testing.T) {
					ctx := context.Background()
					root := t.TempDir()
					keySize := 16
					if algorithm == ParquetAES256GCM {
						keySize = 32
					}
					key := bytes.Repeat([]byte{0x61}, keySize)
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						w.Header().Set("ETag", `"frozen-input"`)
						http.ServeFile(w, r, filepath.Join(root, "input.parquet"))
					}))
					defer server.Close()
					memoryLimit := int64(64 << 20)
					if algorithm == ParquetAES256GCM {
						memoryLimit = 2 << 20
					} // exact-read/low-budget fallback
					config := Config{Workers: 1, MemoryLimitBytes: memoryLimit, LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir(),
						S3:             &S3Config{Endpoint: server.URL, Region: "us-east-1", ForcePathStyle: true, AllowInsecureHTTP: true, AccessKey: "test", SecretKey: "test"},
						TableFunctions: []TableFunction{encryptionRows(count, false)},
						ParquetKeys:    func(context.Context, string, string) ([]byte, error) { return key, nil }}
					db, err := Open(config)
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					inputPath := filepath.Join(root, "input.parquet")
					input, _ := FileURI(inputPath)
					_, err = db.CopyTo(ctx, "SELECT * FROM encryption_rows()", input, CopyOptions{Format: CopyFormatParquet, Compression: codec, ParquetRowGroupRows: 257, ParquetPageRows: 31})
					if err != nil {
						t.Fatal(err)
					}
					plain, err := os.ReadFile(inputPath)
					if err != nil {
						t.Fatal(err)
					}
					query := "SELECT * FROM read_parquet('" + input + "')"
					codecID := int64(0)
					if codec == "snappy" {
						codecID = 1
					}
					for _, sqlCopy := range []bool{false, true} {
						outputPath := filepath.Join(root, fmt.Sprintf("encrypted-%t.parquet", sqlCopy))
						output, _ := FileURI(outputPath)
						if sqlCopy {
							sqlDB, err := OpenSQLDB(config)
							if err != nil {
								t.Fatal(err)
							}
							_, err = sqlDB.ExecContext(ctx, encryptedCopySQL(output, query, base64.StdEncoding.EncodeToString(key), codec))
							sqlDB.Close()
							if err != nil {
								t.Fatal(err)
							}
						} else {
							result, err := db.CopyTo(ctx, "SELECT * FROM read_parquet('s3://test/input.parquet')", output, CopyOptions{Format: CopyFormatParquet, Compression: codec, Encryption: &ParquetEncryptionOptions{Algorithm: algorithm, KeyID: "key-001"}})
							if err != nil || result.Rows != int64(count) {
								t.Fatalf("result=%+v err=%v", result, err)
							}
						}
						data, err := os.ReadFile(outputPath)
						if err != nil {
							t.Fatal(err)
						}
						report := parquetcheck.Encrypted(t, data, key, "key-001", codecID)
						if report.Groups != (count+256)/257 || len(report.Values) != count {
							t.Fatalf("groups=%d rows=%d", report.Groups, len(report.Values))
						}
						for row, values := range report.Values {
							id, note := encryptionValue(row)
							if !reflect.DeepEqual(values, []any{id, note}) {
								t.Fatalf("row %d differs: %v", row, values)
							}
						}
						assertCopiedPageBodies(t, plain, data, key, report.FileAAD)
					}
					if db.MemoryUsed() != 0 {
						t.Fatalf("managed memory leak: %d", db.MemoryUsed())
					}
				})
			}
		}
	}
}

func TestEncryptedParquetPageCopyDictionaryAndFallback(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	key := bytes.Repeat([]byte{0x62}, 16)
	db, err := Open(Config{Workers: 1, LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir(),
		ParquetKeys:     func(context.Context, string, string) ([]byte, error) { return key, nil },
		ParquetReadKeys: func(context.Context, string) ([]byte, error) { return key, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	input, _ := FileURI(filepath.Join(root, "input.parquet"))
	_, err = db.CopyTo(ctx, "SELECT range AS id, CASE WHEN range % 11 = 0 THEN NULL ELSE '重复' END AS note FROM range(1401)", input,
		CopyOptions{Format: CopyFormatParquet, ParquetRowGroupRows: 257, ParquetPageRows: 31})
	if err != nil {
		t.Fatal(err)
	}
	base := " FROM read_parquet('" + input + "')"
	for _, tc := range []struct {
		name, query, codec      string
		group, page, wantGroups int
	}{
		{"dictionary", "SELECT *" + base, "snappy", 0, 0, 6},
		{"filter", "SELECT *" + base + " WHERE id >= 1000", "snappy", 0, 0, 1},
		{"limit", "SELECT *" + base + " LIMIT 19 OFFSET 3", "snappy", 0, 0, 1},
		{"computed", "SELECT id+1 AS id,note" + base, "snappy", 0, 0, 1},
		{"renamed", "SELECT id AS renamed,note" + base, "snappy", 0, 0, 1},
		{"reordered", "SELECT note,id" + base, "snappy", 0, 0, 1},
		{"projected", "SELECT id" + base, "snappy", 0, 0, 1},
		{"sort", "SELECT *" + base + " ORDER BY id DESC", "snappy", 0, 0, 1},
		{"codec", "SELECT *" + base, "identity", 0, 0, 1},
		{"layout", "SELECT *" + base, "snappy", 700, 100, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(root, tc.name+".parquet")
			output, _ := FileURI(path)
			result, err := db.CopyTo(ctx, tc.query, output, CopyOptions{Format: CopyFormatParquet, Compression: tc.codec,
				ParquetRowGroupRows: tc.group, ParquetPageRows: tc.page, Encryption: &ParquetEncryptionOptions{Algorithm: ParquetAES128GCM, KeyID: "key-001"}})
			if err != nil {
				t.Fatal(err)
			}
			want := pageCopyValues(t, db, tc.query)
			got := pageCopyValues(t, db, "SELECT * FROM read_parquet('"+output+"')")
			if !reflect.DeepEqual(got, want) || result.Rows != int64(len(want)) {
				t.Fatal("encrypted COPY changed query results")
			}
			meta := pageCopyMetadata(t, root, path, key)
			if len(meta.RowGroups) != tc.wantGroups {
				t.Fatalf("groups=%d want=%d", len(meta.RowGroups), tc.wantGroups)
			}
			if tc.name == "dictionary" {
				original := pageCopyMetadata(t, root, filepath.Join(root, "input.parquet"), key)
				if !reflect.DeepEqual(meta.Schema, original.Schema) {
					t.Fatal("source schema changed")
				}
				for i, group := range meta.RowGroups {
					m, source := group.Columns[1].MetaData, original.RowGroups[i].Columns[1].MetaData
					if m.DictionaryPageOffset == nil || source.DictionaryPageOffset == nil || !reflect.DeepEqual(m.Statistics, source.Statistics) || !reflect.DeepEqual(m.Encodings, source.Encodings) {
						t.Fatal("dictionary or statistics changed")
					}
				}
			}
			if db.MemoryUsed() != 0 {
				t.Fatalf("managed memory leak: %d", db.MemoryUsed())
			}
		})
	}
}

func pageCopyValues(t *testing.T, db *DB, query string) [][]any {
	t.Helper()
	var values [][]any
	_, err := db.QueryChunks(context.Background(), query, func(chunk *Chunk) error {
		for row := 0; row < chunk.RowCount(); row++ {
			cells := make([]any, chunk.ColumnCount())
			for col := range cells {
				typ, err := chunk.Type(col)
				if err != nil {
					return err
				}
				if typ.ID == "VARCHAR" {
					value, valid, err := chunk.String(row, col)
					if err != nil {
						return err
					}
					if valid {
						cells[col] = value
					}
				} else {
					value, valid, err := chunk.Int64(row, col)
					if err != nil {
						return err
					}
					if valid {
						cells[col] = value
					}
				}
			}
			values = append(values, cells)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return values
}

func pageCopyMetadata(t *testing.T, root, path string, key []byte) parquet.FileMetaData {
	t.Helper()
	driver, err := local.NewDriver(root)
	if err != nil {
		t.Fatal(err)
	}
	uri, err := local.URIFromPath(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := driver.Stat(context.Background(), uri)
	if err != nil {
		t.Fatal(err)
	}
	shared, _ := parquet.NewMetadataCache(1)
	cache := parquet.NewQueryMetadataCache(shared, func(context.Context, string) ([]byte, error) { return key, nil })
	scope := memory.NewManager(8 << 20).NewScope()
	defer scope.Close()
	footer, err := cache.GetOrDiscover(context.Background(), driver, parquet.FooterSource{URI: uri, Size: info.Size, Identity: info.Identity}, scope, memory.NewBufferManager(nil), 0)
	if err != nil {
		t.Fatal(err)
	}
	if scope.Used() != 0 {
		t.Fatalf("metadata memory leak: %d", scope.Used())
	}
	return footer.Metadata
}

func assertCopiedPageBodies(t *testing.T, plain, encrypted, key, fileAAD []byte) {
	t.Helper()
	footerSize := int(binary.LittleEndian.Uint32(plain[len(plain)-8:]))
	meta, err := parquet.DecodeFileMetaData(plain[len(plain)-8-footerSize : len(plain)-8])
	if err != nil {
		t.Fatal(err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	outputOffset := 4
	open := func(module byte, group, col, page int) []byte {
		t.Helper()
		size := 4 + int(binary.LittleEndian.Uint32(encrypted[outputOffset:]))
		frame := encrypted[outputOffset : outputOffset+size]
		aad := append(bytes.Clone(fileAAD), module)
		for _, ordinal := range []int{group, col, page} {
			aad = append(aad, byte(ordinal), byte(ordinal>>8))
		}
		data, err := gcm.Open(nil, frame[4:16], frame[16:], aad)
		if err != nil {
			t.Fatal(err)
		}
		outputOffset += size
		return data
	}
	for gi, group := range meta.RowGroups {
		for ci, chunk := range group.Columns {
			m := chunk.MetaData
			offset := int(m.DataPageOffset)
			for pi := 0; offset < int(m.DataPageOffset+m.TotalCompressedSize); pi++ {
				header, size, err := parquet.DecodePageHeader(plain[offset:])
				if err != nil {
					t.Fatal(err)
				}
				copied, _, err := parquet.DecodePageHeader(open(4, gi, ci, pi))
				if err != nil || copied.UncompressedPageSize != header.UncompressedPageSize || !reflect.DeepEqual(copied.Data, header.Data) {
					t.Fatalf("page header changed: %v", err)
				}
				body := plain[offset+size : offset+size+int(header.CompressedPageSize)]
				if !bytes.Equal(body, open(2, gi, ci, pi)) {
					t.Fatalf("compressed body changed: group=%d col=%d page=%d", gi, ci, pi)
				}
				offset += size + len(body)
			}
		}
	}
	footerStart := len(encrypted) - 8 - int(binary.LittleEndian.Uint32(encrypted[len(encrypted)-8:]))
	if outputOffset != footerStart {
		t.Fatalf("page coverage ends at %d, footer starts at %d", outputOffset, footerStart)
	}
}
