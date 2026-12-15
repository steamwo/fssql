package gosql

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	exportpkg "github.com/steamwo/fssql/internal/export"
)

// TestRollingParquetRecovery 验证清单提交恢复不依赖源查询或加密密钥，并拒绝变化的文件及未结束查询
func TestRollingParquetRecovery(t *testing.T) {
	for _, mode := range []string{"committed", "committing", "changed_part", "changed_manifest", "unfinished"} {
		t.Run(mode, func(t *testing.T) {
			root, manifests := t.TempDir(), t.TempDir()
			config := Config{LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: manifests,
				ParquetKeys: func(context.Context, string, string) ([]byte, error) { return bytes.Repeat([]byte{9}, 16), nil }}
			db, err := Open(config)
			if err != nil {
				t.Fatal(err)
			}
			directory, _ := FileURI(root)
			result, err := db.CopyTo(context.Background(), "SELECT id FROM range(13) AS t(id)", directory, CopyOptions{Format: CopyFormatParquet, ParquetRowGroupRows: 3, ParquetRowGroupsPerFile: 2,
				Encryption: &ParquetEncryptionOptions{Algorithm: ParquetAES128GCM, KeyID: "recover-key"}})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			journalPath := filepath.Join(manifests, result.JobID+".json")
			journal, err := os.ReadFile(journalPath)
			if err != nil {
				t.Fatal(err)
			}
			var manifest exportpkg.Manifest
			if err := json.Unmarshal(journal, &manifest); err != nil {
				t.Fatal(err)
			}
			manifestPath := filepath.Join(root, "manifest.json")
			switch mode {
			case "committing", "unfinished":
				manifest.ExportState = exportpkg.ExportStateCommitting
				if mode == "unfinished" {
					manifest.ExportState = exportpkg.ExportStateWriting
				}
				journal, err := json.Marshal(&manifest)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(journalPath, journal, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(manifestPath); err != nil {
					t.Fatal(err)
				}
			case "changed_part":
				if err := os.WriteFile(filepath.Join(root, manifest.FileStates[0].Path), []byte("changed"), 0o600); err != nil {
					t.Fatal(err)
				}
			case "changed_manifest":
				if err := os.WriteFile(manifestPath, []byte("foreign manifest"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			config.ParquetKeys = nil
			db, err = Open(config)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			recovered, err := db.RecoverExport(context.Background(), result.JobID)
			if mode == "unfinished" {
				if !errors.Is(err, ErrExportNotRecoverable) {
					t.Fatalf("unfinished query recovered: %v", err)
				}
				if _, err := os.Stat(manifestPath); !os.IsNotExist(err) {
					t.Fatal("unfinished query gained a final manifest")
				}
				return
			}
			if mode == "changed_part" || mode == "changed_manifest" {
				if err == nil {
					t.Fatal("changed output was accepted")
				}
				return
			}
			data, readErr := os.ReadFile(manifestPath)
			if err != nil || readErr != nil || recovered.Destination != result.ManifestURI || recovered.Bytes != int64(len(data)) || db.MemoryUsed() != 0 {
				t.Fatalf("recovered=%+v err=%v read=%v memory=%d", recovered, err, readErr, db.MemoryUsed())
			}
			entries, err := os.ReadDir(root)
			if err != nil || len(entries) != len(result.Files)+1 {
				t.Fatalf("recovery rewrote query output: entries=%d err=%v", len(entries), err)
			}
		})
	}
}
