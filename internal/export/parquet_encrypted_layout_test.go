package export

import "testing"

// TestEncryptedParquetLayoutDefaults 验证加密默认行组、显式配置和页序号边界
func TestEncryptedParquetLayoutDefaults(t *testing.T) {
	for _, tc := range []struct {
		name    string
		opts    ParquetWriteOptions
		group   int
		page    int
		wantErr bool
	}{
		{name: "plain", group: 122880, page: 512},
		{name: "encrypted_default", opts: ParquetWriteOptions{Encryption: &ParquetEncryptionConfig{}}, group: 122880, page: 512},
		{name: "encrypted_explicit", opts: ParquetWriteOptions{Encryption: &ParquetEncryptionConfig{}, RowGroupRows: 2048}, group: 2048, page: 512},
		{name: "encrypted_small", opts: ParquetWriteOptions{Encryption: &ParquetEncryptionConfig{}, RowGroupRows: 3}, group: 3, page: 3},
		{name: "encrypted_page_boundary", opts: ParquetWriteOptions{Encryption: &ParquetEncryptionConfig{}, RowGroupRows: 65536, PageRows: 2}, group: 65536, page: 2},
		{name: "encrypted_page_overflow", opts: ParquetWriteOptions{Encryption: &ParquetEncryptionConfig{}, RowGroupRows: 65537, PageRows: 2}, wantErr: true},
		{name: "encrypted_page_exceeds_default", opts: ParquetWriteOptions{Encryption: &ParquetEncryptionConfig{}, PageRows: 122881}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NormalizeParquetLayout(tc.opts)
			if (err != nil) != tc.wantErr {
				t.Fatalf("layout=%+v err=%v wantErr=%v", got, err, tc.wantErr)
			}
			if err == nil && (got.RowGroupRows != tc.group || got.PageRows != tc.page) {
				t.Fatalf("group/page=%d/%d want=%d/%d", got.RowGroupRows, got.PageRows, tc.group, tc.page)
			}
		})
	}
}
