package parquet

import (
	"bytes"
	"context"
	"testing"

	"github.com/golang/snappy"
	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

func TestDecodedPagesReuseAccountedStorageWithoutAliasingOutput(t *testing.T) {
	data := headerLookaheadFixture()
	driver := &recordingDriver{data: data}
	uri, _ := vfs.ParseURI("mem://x/decode-reuse")
	manager := memory.NewManager(1 << 20)
	scope := manager.NewScope()
	buffers := memory.NewBufferManager(nil)
	cursor, err := NewColumnCursor(driver, uri, vfs.ObjectIdentity{ETag: "e", Size: int64(len(data))}, &ColumnMetaData{Type: TypeInt32, Codec: CodecUncompressed, NumValues: 96, TotalCompressedSize: int64(len(data))}, requiredInt32Leaf(), scope, buffers)
	if err != nil {
		t.Fatal(err)
	}
	first, err := cursor.ReadScalar(context.Background(), 32)
	if err != nil {
		t.Fatal(err)
	}
	scratch := cursor.decodeScratch
	if scratch == nil || scope.UsedByTag(memory.TagParquetDecode) != 128 {
		t.Fatal("consumed page storage was not retained/accounted")
	}
	second, err := cursor.ReadScalar(context.Background(), 32)
	if err != nil {
		t.Fatal(err)
	}
	if cursor.decodeScratch != scratch {
		t.Fatal("equal-sized page was reallocated")
	}
	third, err := cursor.ReadScalar(context.Background(), 32)
	if err != nil {
		t.Fatal(err)
	}
	if cursor.decodeScratch != nil || scope.UsedByTag(memory.TagParquetDecode) != 0 {
		t.Fatal("last page retained storage")
	}
	for row := 0; row < 32; row++ {
		for i, output := range []interface{ Int32(int) (int32, bool) }{first, second, third} {
			if got, valid := output.Int32(row); !valid || got != int32(i*32+row) {
				t.Fatalf("retained output %d row %d changed: %d/%v", i, row, got, valid)
			}
		}
	}
	first.Release()
	second.Release()
	third.Release()
	cursor.Close()
	if manager.Used() != 0 {
		t.Fatalf("managed leak: %d", manager.Used())
	}
}

func TestDecodeScratchReclaimsOnSizeChangeFailureAndRangePressure(t *testing.T) {
	for _, mode := range []string{"resize", "decode_error", "range_pressure", "close"} {
		t.Run(mode, func(t *testing.T) {
			manager := memory.NewManager(128)
			scope := manager.NewScope()
			buffers := memory.NewBufferManager(nil)
			cached, err := buffers.Allocate(scope, memory.TagParquetDecode, 128)
			if err != nil {
				t.Fatal(err)
			}
			uri, _ := vfs.ParseURI("mem://x/decode-reuse")
			cursor := &ColumnCursor{scope: scope, bm: buffers, decodeScratch: cached, driver: &recordingDriver{data: make([]byte, 128)}, uri: uri, end: 128}
			switch mode {
			case "resize":
				out, err := cursor.decompressPage(CodecUncompressed, make([]byte, 64), 64)
				if err != nil {
					t.Fatal(err)
				}
				if out == cached || manager.Used() != 64 {
					t.Fatal("larger capacity retained for smaller page")
				}
				out.Release()
			case "decode_error":
				out, err := cursor.decompressPage(CodecSnappy, []byte{128, 1}, 128)
				if err == nil || out != nil {
					t.Fatal("corrupt page accepted")
				}
			case "range_pressure":
				out, err := cursor.readRange(context.Background(), 0, 64, memory.TagParquetCompressed)
				if err != nil {
					t.Fatal(err)
				}
				if cursor.decodeScratch != nil || manager.Used() != 64 {
					t.Fatal("optional cache blocked range allocation")
				}
				out.Release()
			}
			cursor.Close()
			if manager.Used() != 0 {
				t.Fatalf("managed leak: %d", manager.Used())
			}
		})
	}
}

func TestSnappyDecodeUsesDestinationAndRejectsCorruption(t *testing.T) {
	payload := bytes.Repeat([]byte("managed-plaintext-"), 4096)
	encoded := snappy.Encode(nil, payload)
	dst := make([]byte, len(payload))
	allocations := testing.AllocsPerRun(100, func() {
		if err := decodeSnappyInto(dst, encoded); err != nil {
			panic(err)
		}
	})
	if allocations != 0 || !bytes.Equal(dst, payload) {
		t.Fatalf("decode allocated %g or changed payload", allocations)
	}
	for _, corrupt := range [][]byte{encoded[:len(encoded)-1], append(append([]byte(nil), encoded...), 0), {255, 255, 255, 255, 127}} {
		if err := decodeSnappyInto(dst, corrupt); err == nil {
			t.Fatal("corrupt/trailing Snappy input accepted")
		}
	}
}
