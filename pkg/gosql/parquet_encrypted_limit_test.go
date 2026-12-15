package gosql

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/format/parquet"
	"github.com/steamwo/fssql/test/parquetcheck"
)

// TestParquetEncryptedRowGroupLimit 验证实际写出跨越行组边界、调整布局及失败清理
func TestParquetEncryptedRowGroupLimit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rows      int
		groupRows int
		encrypted bool
		wantErr   bool
	}{
		{name: "plain_over_boundary", rows: 32769, groupRows: 1},
		{name: "encrypted_boundary", rows: 32768, groupRows: 1, encrypted: true},
		{name: "encrypted_overflow", rows: 32769, groupRows: 1, encrypted: true, wantErr: true},
		{name: "encrypted_larger_group", rows: 32769, groupRows: 2, encrypted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			key := bytes.Repeat([]byte{9}, 16)
			db, err := Open(Config{
				Workers: 1, MemoryLimitBytes: 256 << 20,
				TableFunctions: []TableFunction{encryptionRows(tc.rows, false)},
				LocalFiles:     &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir(),
				ParquetKeys: func(context.Context, string, string) ([]byte, error) { return key, nil },
			})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			path := filepath.Join(root, "boundary.parquet")
			uri, err := FileURI(path)
			if err != nil {
				t.Fatal(err)
			}
			options := CopyOptions{Format: CopyFormatParquet, ParquetRowGroupRows: tc.groupRows}
			if tc.encrypted {
				options.Encryption = &ParquetEncryptionOptions{Algorithm: ParquetAES128GCM, KeyID: "boundary-key"}
			}
			result, err := db.CopyTo(context.Background(), "SELECT * FROM encryption_rows()", uri, options)
			if (err != nil) != tc.wantErr || db.MemoryUsed() != 0 {
				t.Fatalf("result=%+v err=%v memory=%d", result, err, db.MemoryUsed())
			}
			if tc.wantErr {
				for _, message := range []string{"encrypted", "32768", "ParquetRowGroupRows", "split", "row_group_rows=1", "page_rows=1"} {
					if !strings.Contains(err.Error(), message) {
						t.Fatalf("error %q is missing %q", err, message)
					}
				}
				if !reflect.DeepEqual(result, ExportResult{}) {
					t.Fatalf("failed export returned a result: %+v", result)
				}
				entries, readErr := os.ReadDir(root)
				if readErr != nil || len(entries) != 0 {
					t.Fatalf("incomplete output remains: %v err=%v", entries, readErr)
				}
				return
			}
			if result.Rows != int64(tc.rows) {
				t.Fatalf("rows=%d want=%d", result.Rows, tc.rows)
			}
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			wantGroups := (tc.rows + tc.groupRows - 1) / tc.groupRows
			if !tc.encrypted {
				footerLen := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
				meta, err := parquet.DecodeFileMetaData(data[len(data)-8-footerLen : len(data)-8])
				if err != nil || meta.NumRows != int64(tc.rows) || len(meta.RowGroups) != wantGroups {
					t.Fatalf("plain metadata rows=%d groups=%d err=%v", meta.NumRows, len(meta.RowGroups), err)
				}
				for i, group := range meta.RowGroups {
					if group.Ordinal != nil {
						t.Fatalf("plain group %d has an encryption ordinal", i)
					}
				}
				return
			}
			decoded := parquetcheck.Encrypted(t, data, key, "boundary-key", 1)
			if decoded.Groups != wantGroups || len(decoded.Values) != tc.rows {
				t.Fatalf("groups=%d rows=%d want=%d/%d", decoded.Groups, len(decoded.Values), wantGroups, tc.rows)
			}
			for row, values := range decoded.Values {
				id, note := encryptionValue(row)
				if !reflect.DeepEqual(values, []any{id, note}) {
					t.Fatalf("row %d got=%v want=%v", row, values, []any{id, note})
				}
			}
		})
	}
}
