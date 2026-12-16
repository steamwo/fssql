package parquet

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/golang/snappy"
	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/format/scan"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

func headerLookaheadFixture() []byte {
	var data []byte
	for page := 0; page < 3; page++ {
		body := make([]byte, 32*4)
		for row := 0; row < 32; row++ {
			binary.LittleEndian.PutUint32(body[row*4:], uint32(page*32+row))
		}
		data = append(data, cursorDataPageHeader(32, len(body), EncodingPlain)...)
		data = append(data, body...)
	}
	return data
}

func TestReadWindowCrossesPagesAndRefills(t *testing.T) {
	const pages, rows = 256, 512
	var data []byte
	for page := 0; page < pages; page++ {
		values := make([]int32, rows)
		for row := range values {
			values[row] = int32(page*rows + row)
		}
		data = append(data, skipTestIntPage(t, values, false, page%2 != 0, CodecUncompressed, nil)...)
	}
	for _, mutateAt := range []int{0, 3} {
		cursor, driver, scope := skipTestCursor(t, data, pages*rows, false, CodecUncompressed)
		cursor.uri.Scheme = "s3"
		driver.mutateAt = mutateAt
		read := 0
		var err error
		for read < pages*rows {
			out, readErr := cursor.ReadScalar(context.Background(), 1024)
			err = readErr
			if err != nil {
				break
			}
			for row := 0; row < out.Count(); row++ {
				if value, valid := out.Int32(row); !valid || value != int32(read+row) {
					t.Fatalf("row=%d value=%d/%v", read+row, value, valid)
				}
			}
			read += out.Count()
			out.Release()
		}
		if mutateAt != 0 {
			if !errors.Is(err, vfs.ErrObjectChanged) || len(driver.ranges) != mutateAt {
				t.Fatalf("error=%v requests=%d", err, len(driver.ranges))
			}
		} else if err != nil || cursor.Metrics().Requests > 8 || cursor.Metrics().PagesRead != pages {
			t.Fatalf("error=%v metrics=%+v", err, cursor.Metrics())
		}
		var next int64
		for _, request := range driver.ranges {
			if request.Offset != next {
				t.Fatalf("expected contiguous range at %d, got %+v", next, request)
			}
			next += request.Length
			if request.Length > maxColumnReadWindow || request.Offset+request.Length > int64(len(data)) || request.Expected == nil {
				t.Fatalf("unsafe range: %+v", request)
			}
		}
		if mutateAt == 0 && (next != int64(len(data)) || len(driver.ranges) != 3) {
			t.Fatalf("bytes=%d file=%d requests=%d", next, len(data), len(driver.ranges))
		}
		cursor.Close()
		if scope.Used() != 0 {
			t.Fatalf("managed leak=%d", scope.Used())
		}
	}
}

func TestS3LargePageReadsOnlyMissingSuffix(t *testing.T) {
	const rows = 80000
	data := skipTestIntPage(t, make([]int32, rows), false, false, CodecUncompressed, nil)
	cursor, driver, _ := skipTestCursor(t, data, rows, false, CodecUncompressed)
	cursor.uri.Scheme = "s3"
	out, err := cursor.ReadScalar(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	out.Release()
	if len(driver.ranges) != 2 || driver.ranges[1].Offset != driver.ranges[0].Length || cursor.Metrics().TransferredBytes != int64(len(data)) {
		t.Fatalf("ranges=%+v metrics=%+v", driver.ranges, cursor.Metrics())
	}
}

func TestReadWindowOwnsCopiesAndReclaimsUnderPressure(t *testing.T) {
	uri, _ := vfs.ParseURI("mem://x/read-window")
	for _, mode := range []string{"copy", "decode", "cancel", "cache_pressure", "allocation_race"} {
		t.Run(mode, func(t *testing.T) {
			manager := memory.NewManager(1024)
			scope := manager.NewScope()
			buffers := memory.NewBufferManager(nil)
			if mode == "allocation_race" {
				buffers = memory.NewBufferManager(func(size int) ([]byte, error) {
					if size > 64 {
						return nil, memory.ErrLimitExceeded
					}
					return make([]byte, size), nil
				})
			}
			plain := bytes.Repeat([]byte{7}, 960)
			encoded := snappy.Encode(nil, plain)
			data := append(bytes.Clone(encoded), make([]byte, 1024-len(encoded))...)
			driver := &recordingDriver{data: data}
			cursor := &ColumnCursor{driver: driver, uri: uri, end: int64(len(data)), scope: scope, bm: buffers}
			body, err := cursor.readPageBody(context.Background(), 0, int64(len(encoded)))
			if err != nil {
				t.Fatal(err)
			}
			if mode == "allocation_race" {
				if cursor.readWindow != nil || len(driver.ranges) != 2 || driver.ranges[1].Length != int64(len(encoded)) {
					t.Fatal("optional window prevented exact read")
				}
			} else if cursor.readWindow == nil || cursor.readWindow.Len() > 1024/8 {
				t.Fatal("window did not respect available budget")
			}
			switch mode {
			case "copy":
				body.Bytes()[0] ^= 1
				again, err := cursor.readRange(context.Background(), 0, int64(len(encoded)), memory.TagParquetRange)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(again.Bytes(), encoded) || len(driver.ranges) != 1 {
					t.Fatal("cache was mutated or refetched")
				}
				again.Release()
			case "decode":
				decoded, err := cursor.decompressPage(CodecSnappy, body.Bytes(), len(plain))
				if err != nil {
					t.Fatal(err)
				}
				if cursor.readWindow != nil || !bytes.Equal(decoded.Bytes(), plain) {
					t.Fatal("window obstructed decoding")
				}
				decoded.Release()
			case "cancel":
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				if _, err := cursor.readPageBody(ctx, 0, 1); !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				if _, err := cursor.readRange(ctx, 0, 1, memory.TagParquetRange); !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case "cache_pressure":
				held, err := scope.Reserve(memory.TagVector, scope.Available())
				if err != nil {
					t.Fatal(err)
				}
				again, err := cursor.readRange(context.Background(), 0, 64, memory.TagParquetRange)
				if err != nil {
					t.Fatal(err)
				}
				if cursor.readWindow != nil {
					t.Fatal("window blocked exact range allocation")
				}
				again.Release()
				held.Release()
			}
			body.Release()
			cursor.Close()
			if manager.Used() != 0 || manager.Peak() > manager.Limit() {
				t.Fatalf("used=%d peak=%d", manager.Used(), manager.Peak())
			}
		})
	}
}

func TestReadWindowKeepsLaterRejectedPagesUnread(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		data, pages := indexTestFixture(t, false, false, CodecUncompressed)
		if !indexed {
			// Inline page bounds exercise the same decision without indexes.
			data = nil
			for _, page := range pages {
				values := make([]int32, 512)
				for row := range values {
					values[row] = int32(page.firstRow / 512)
				}
				zero := int64(0)
				raw := skipTestIntPage(t, values, false, false, CodecUncompressed, &Statistics{MinValue: page.min, MaxValue: page.max, NullCount: &zero})
				data = append(data, raw...)
			}
		}
		var cursor *ColumnCursor
		var driver *recordingDriver
		if indexed {
			cursor, driver, _ = indexTestCursor(t, data, pages, 1536, false, CodecUncompressed, testColumnIndex(pages, true))
		} else {
			cursor, driver, _ = skipTestCursor(t, data, 1536, false, CodecUncompressed)
			first, firstSize, _ := DecodePageHeader(data)
			pages[1].offset = int64(firstSize) + int64(first.CompressedPageSize)
		}
		cursor.uri.Scheme = "s3"
		filter := scan.Filter{Column: "x", Op: scan.NotEqual, Value: scan.Literal{Type: types.LogicalType{ID: types.Integer}, Int64: 1}}
		if skipped, _, err := cursor.pruneFilterPage(context.Background(), filter); err != nil || skipped != 0 {
			t.Fatalf("skip=%d err=%v", skipped, err)
		}
		out, err := cursor.ReadScalar(context.Background(), 512)
		if err != nil {
			t.Fatal(err)
		}
		out.Release()
		if indexed && driver.ranges[len(driver.ranges)-1].Offset != pages[0].offset {
			t.Fatal("accepted indexed page split across requests")
		}
		if skipped, _, err := cursor.pruneFilterPage(context.Background(), filter); err != nil || skipped != 512 {
			t.Fatalf("skip=%d err=%v", skipped, err)
		}
		for _, request := range driver.ranges {
			if request.Offset < pages[1].offset+int64(pages[1].size) && request.Offset+request.Length > pages[1].offset+128 {
				t.Fatalf("window read rejected body (indexed=%v): %+v", indexed, request)
			}
		}
		cursor.Close()
	}
}

func TestColumnCursorReusesBoundedReadWindow(t *testing.T) {
	data := headerLookaheadFixture()
	driver := &recordingDriver{data: data}
	uri, _ := vfs.ParseURI("mem://x/header-lookahead")
	m := memory.NewManager(1 << 20)
	scope := m.NewScope()
	bm := memory.NewBufferManager(nil)
	cursor, err := NewColumnCursor(driver, uri, vfs.ObjectIdentity{ETag: "e", Size: int64(len(data))}, &ColumnMetaData{Type: TypeInt32, Codec: CodecUncompressed, NumValues: 96, TotalCompressedSize: int64(len(data))}, requiredInt32Leaf(), scope, bm)
	if err != nil {
		t.Fatal(err)
	}
	for base := 0; base < 96; {
		out, err := cursor.ReadScalar(context.Background(), 47)
		if err != nil {
			t.Fatal(err)
		}
		for row := 0; row < out.Count(); row++ {
			if value, valid := out.Int32(row); !valid || value != int32(base+row) {
				t.Fatalf("row=%d value=%d valid=%v", base+row, value, valid)
			}
		}
		base += out.Count()
		out.Release()
	}
	cursor.Close()
	if cursor.Metrics().Requests != 2 || cursor.Metrics().PagesRead != 3 {
		t.Fatalf("expected first header plus one body window: %+v", cursor.Metrics())
	}
	for _, request := range driver.ranges {
		if request.Offset < 0 || request.Length > int64(len(data))-request.Offset || request.Length > maxColumnReadWindow || request.Expected == nil || request.Expected.ETag != "e" {
			t.Fatalf("unsafe lookahead range: %+v", request)
		}
	}
	if m.Used() != 0 {
		t.Fatalf("managed leak=%d", m.Used())
	}
}

func TestReadWindowFailureAndBudgetFallback(t *testing.T) {
	uri, _ := vfs.ParseURI("mem://x/header-lookahead")
	for _, limit := range []int64{64, 200} {
		m := memory.NewManager(limit)
		scope := m.NewScope()
		bm := memory.NewBufferManager(nil)
		driver := &recordingDriver{data: make([]byte, 512)}
		cursor := &ColumnCursor{driver: driver, uri: uri, end: 512, scope: scope, bm: bm}
		// A 64-byte body fits even when the optional window has no budget.
		body, err := cursor.readPageBody(context.Background(), 0, 64)
		if err != nil || body.Len() != 64 || cursor.readWindow != nil {
			t.Fatalf("limit=%d body=%v err=%v", limit, body, err)
		}
		body.Release()
		cursor.Close()
		if m.Used() != 0 {
			t.Fatalf("limit=%d managed leak=%d", limit, m.Used())
		}
	}
	m := memory.NewManager(1 << 20)
	scope := m.NewScope()
	bm := memory.NewBufferManager(nil)
	data := headerLookaheadFixture()
	driver := &recordingDriver{data: data, mutateAt: 2}
	cursor, err := NewColumnCursor(driver, uri, vfs.ObjectIdentity{ETag: "e", Size: int64(len(data))}, &ColumnMetaData{Type: TypeInt32, Codec: CodecUncompressed, NumValues: 96, TotalCompressedSize: int64(len(data))}, requiredInt32Leaf(), scope, bm)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := cursor.ReadScalar(context.Background(), 96); !errors.Is(err, vfs.ErrObjectChanged) || out != nil {
		t.Fatalf("object change out=%v err=%v", out, err)
	}
	cursor.Close()
	if len(driver.ranges) != 2 || m.Used() != 0 {
		t.Fatalf("I/O error retried or leaked: reads=%d managed=%d", len(driver.ranges), m.Used())
	}
}
