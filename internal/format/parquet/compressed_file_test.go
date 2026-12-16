package parquet

import (
	"bytes"
	"context"
	"errors"
	"hash/crc32"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/fileset"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

func TestCompressedFileVisitColumn(t *testing.T) {
	for _, v2 := range []bool{false, true} {
		for _, fault := range []string{"none", "checksum", "truncated", "count", "callback", "cancelled"} {
			t.Run(map[bool]string{false: "v1", true: "v2"}[v2]+"/"+fault, func(t *testing.T) {
				page := skipTestIntPage(t, []int32{1, -1, 3, 4, -1, 6, 7}, true, v2, CodecSnappy, nil)
				h, size, err := DecodePageHeader(page)
				if err != nil {
					t.Fatal(err)
				}
				payload := page[size:]
				crc := int32(crc32.ChecksumIEEE(payload))
				h.CRC = &crc
				header, err := EncodePageHeader(h)
				if err != nil {
					t.Fatal(err)
				}
				page = append(header, payload...)
				pages := 2
				if fault == "none" {
					pages = 64
				}
				data := []byte("PAR1")
				for i := 0; i < pages; i++ {
					data = append(data, page...)
				}
				if fault == "checksum" {
					data[len(data)-1] ^= 1
				}
				uri, _ := vfs.ParseURI("mem://x/compressed.parquet")
				driver := &runtimeBindDriver{recordingDriver: &recordingDriver{data: data}, uri: uri}
				registry, err := vfs.NewRegistry(driver)
				if err != nil {
					t.Fatal(err)
				}
				cache, _ := NewMetadataCache(1)
				scope := memory.NewManager(1 << 20).NewScope()
				defer scope.Close()
				binder, err := NewSourceBinder(registry, cache, scope, memory.NewBufferManager(nil))
				if err != nil {
					t.Fatal(err)
				}
				m := &ColumnMetaData{Type: TypeInt32, Codec: CodecSnappy, NumValues: int64(pages * 7), DataPageOffset: 4, TotalCompressedSize: int64(len(data) - 4)}
				if fault == "truncated" {
					m.TotalCompressedSize--
				}
				if fault == "count" {
					m.NumValues--
				}
				file := &CompressedFile{binder: binder, file: fileset.FileSnapshot{URI: uri}, schema: &SchemaTree{Leaves: []*SchemaNode{optionalInt32Leaf()}},
					Metadata: FileMetaData{RowGroups: []RowGroup{{Columns: []ColumnChunk{{MetaData: m}}}}}}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if fault == "cancelled" {
					cancel()
				}
				calls := 0
				callbackErr := errors.New("callback failed")
				err = file.VisitColumn(ctx, 0, 0, func(header PageHeader, body []byte) error {
					calls++
					if header.Type != h.Type || !bytes.Equal(body, payload) {
						t.Fatal("page body changed or includes lookahead")
					}
					if fault == "callback" {
						return callbackErr
					}
					return nil
				})
				if (err == nil) != (fault == "none") {
					t.Fatalf("error=%v fault=%s", err, fault)
				}
				if fault == "callback" && !errors.Is(err, callbackErr) {
					t.Fatalf("error=%v", err)
				}
				if fault == "cancelled" && !errors.Is(err, context.Canceled) {
					t.Fatalf("error=%v", err)
				}
				if fault == "none" && (calls != pages || len(driver.ranges) != 2) {
					t.Fatalf("pages=%d requests=%d", calls, len(driver.ranges))
				}
				if scope.Used() != 0 {
					t.Fatalf("managed leak=%d", scope.Used())
				}
			})
		}
	}
}
