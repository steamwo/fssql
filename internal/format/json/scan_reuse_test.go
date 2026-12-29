package json

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

func newReuseScan(t *testing.T, data []byte, opts NDJSONScanOptions) (*NDJSONSource, *trackingNDJSONDriver, *memory.Scope) {
	t.Helper()
	driver := &trackingNDJSONDriver{memDriver: newMem(t, data, vfs.Capabilities(vfs.RandomRead, vfs.ParallelRandomRead))}
	registry, err := vfs.NewRegistry(driver)
	if err != nil {
		t.Fatal(err)
	}
	buffers := memory.NewBufferManager(nil)
	bindScope := memory.NewManager(64 << 20).NewScope()
	binder, err := NewNDJSONBinder(registry, bindScope, buffers)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := binder.Bind(context.Background(), driver.uri.String(), NDJSONBindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := bindScope.Close(); err != nil {
		t.Fatal(err)
	}
	scope := memory.NewManager(64 << 20).NewScope()
	source, err := NewNDJSONSource(context.Background(), registry, binding, opts, scope, buffers)
	if err != nil {
		t.Fatal(err)
	}
	// Exclude schema sampling and split-boundary discovery from payload I/O.
	driver.reset(0)
	t.Cleanup(func() {
		if err := source.Close(); err != nil {
			t.Error(err)
		}
		if used := scope.Used(); used != 0 {
			t.Errorf("managed bytes after close=%d", used)
		}
		if err := scope.Close(); err != nil {
			t.Error(err)
		}
	})
	return source, driver, scope
}

func TestNDJSONReuseReadsPayloadOnce(t *testing.T) {
	data := bytes.Repeat([]byte("{\"a\":1}\n"), 2048*16)
	for _, parallel := range []bool{false, true} {
		t.Run(fmt.Sprint(parallel), func(t *testing.T) {
			source, driver, scope := newReuseScan(t, data, NDJSONScanOptions{EnableParallel: parallel})
			rows := collect(t, source, 1)
			if len(rows) != 32768 {
				t.Fatalf("rows=%d", len(rows))
			}
			for _, value := range rows {
				if value != 1 {
					t.Fatalf("value=%d", value)
				}
			}
			if got := driver.totalBytes(); got != int64(len(data)) {
				t.Fatalf("requested bytes=%d want=%d", got, len(data))
			}
			if scope.Used() != 0 {
				t.Fatalf("managed bytes at EOF=%d", scope.Used())
			}
		})
	}
}

func TestNDJSONReuseConcurrentSplitBoundaries(t *testing.T) {
	// Nonaligned ranges cross records; the final record has no newline.
	data := bytes.TrimSuffix(fixture(8193), []byte("\n"))
	source, _, scope := newReuseScan(t, data, NDJSONScanOptions{EnableParallel: true, TargetRangeBytes: 8191})
	if len(source.jobs) < 2 {
		t.Fatal("expected multiple split jobs")
	}
	ids := collect(t, source, 4)
	if len(ids) != 8193 {
		t.Fatalf("rows=%d", len(ids))
	}
	for i, id := range ids {
		if id != int64(i) {
			t.Fatalf("row %d id=%d", i, id)
		}
	}
	if scope.Used() != 0 {
		t.Fatalf("managed bytes at EOF=%d", scope.Used())
	}
}

func TestNDJSONReuseReleasesPendingState(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		for _, stop := range []string{"close", "cancel", "decode_error"} {
			t.Run(fmt.Sprintf("parallel=%v/%s", parallel, stop), func(t *testing.T) {
				data := bytes.Repeat([]byte("{\"a\":1}\n"), 2048*3)
				if stop == "decode_error" {
					data = append(data, []byte("{\"a\":}\n")...)
				}
				source, _, scope := newReuseScan(t, data, NDJSONScanOptions{EnableParallel: parallel})
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				chunk, ok, err := source.Next(ctx)
				if err != nil || !ok {
					t.Fatalf("first Next: ok=%v err=%v", ok, err)
				}
				chunk.Release()
				switch stop {
				case "close":
					if err := source.Close(); err != nil {
						t.Fatal(err)
					}
					if c, ok, err := source.Next(ctx); c != nil || ok || err != nil {
						t.Fatalf("Next after close: chunk=%v ok=%v err=%v", c, ok, err)
					}
				case "cancel":
					cancel()
					if _, _, err := source.Next(ctx); err != context.Canceled {
						t.Fatalf("cancel error=%v", err)
					}
				case "decode_error":
					for {
						c, ok, err := source.Next(ctx)
						if err != nil {
							break
						}
						if !ok {
							t.Fatal("expected malformed record error")
						}
						c.Release()
					}
				}
				if scope.Used() != 0 {
					t.Fatalf("managed bytes after %s=%d", stop, scope.Used())
				}
			})
		}
	}
}

func TestRecordBatchDecoderReuseOwnsResults(t *testing.T) {
	scope := memory.NewManager(16 << 20).NewScope()
	buffers := memory.NewBufferManager(nil)
	var decoder recordBatchDecoder
	var held []*vector.DataChunk
	defer func() {
		for _, chunk := range held {
			chunk.Release()
		}
		decoder.close()
		if scope.Used() != 0 {
			t.Errorf("managed bytes=%d", scope.Used())
		}
		if err := scope.Close(); err != nil {
			t.Error(err)
		}
	}()
	schema := []types.StructField{{Name: "xs", Type: types.NewList(types.NewList(types.LogicalType{ID: types.BigInt}))}}
	for i := 0; i < 80; i++ {
		schema = append(schema, types.StructField{Name: fmt.Sprintf("f%d", i), Type: types.LogicalType{ID: types.Varchar}})
	}
	lists := []string{"[[1,2],[],[3]]", "[]", "[[4],[5,6,7,8]]", "null"}
	for batch, list := range lists {
		var record strings.Builder
		fmt.Fprintf(&record, `{"xs":%s`, list)
		for i := 79; i >= 0; i-- {
			fmt.Fprintf(&record, `,"f%d":"batch-%d-field-%d"`, i, batch, i)
		}
		record.WriteByte('}')
		c, err := decoder.decode([][]byte{[]byte(record.String())}, schema, ProjectedPathSet{}, scope, buffers, recordDecodePolicy{})
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}
	// Close cursor state before inspecting retained, independently owned batches.
	decoder.close()
	lengths := []uint32{3, 0, 2}
	for batch, c := range held {
		for i := 0; i < 80; i++ {
			got, ok := c.Columns[i+1].String(0)
			want := fmt.Sprintf("batch-%d-field-%d", batch, i)
			if !ok || got != want {
				t.Fatalf("batch=%d field=%d got=%q valid=%v", batch, i, got, ok)
			}
		}
		entry, ok := c.Columns[0].ListEntry(0)
		if batch == 3 {
			if ok {
				t.Fatal("expected NULL list")
			}
			continue
		}
		if !ok || entry.Length != lengths[batch] {
			t.Fatalf("batch=%d list=%+v valid=%v", batch, entry, ok)
		}
	}
	for _, check := range []struct {
		batch, outer int
		values       []int64
	}{{0, 0, []int64{1, 2}}, {0, 1, nil}, {0, 2, []int64{3}}, {2, 0, []int64{4}}, {2, 1, []int64{5, 6, 7, 8}}} {
		inner := held[check.batch].Columns[0].Children()[0]
		entry, ok := inner.ListEntry(check.outer)
		if !ok || int(entry.Length) != len(check.values) {
			t.Fatalf("inner list=%+v valid=%v", entry, ok)
		}
		for i, want := range check.values {
			got, ok := inner.Children()[0].Int64(int(entry.Offset) + i)
			if !ok || got != want {
				t.Fatalf("nested value=%d valid=%v want=%d", got, ok, want)
			}
		}
	}
}

type shortReuseDriver struct {
	*memDriver
	enabled bool
	empty   bool
	reads   int
}

func (d *shortReuseDriver) ReadRange(ctx context.Context, request vfs.RangeRequest, scope *memory.Scope, bm *memory.BufferManager) (vfs.RangeResult, error) {
	if d.enabled {
		d.reads++
		if d.empty {
			request.Length = 0
		} else {
			request.Length--
		}
	}
	return d.memDriver.ReadRange(ctx, request, scope, bm)
}

func TestNDJSONReuseRejectsShortRange(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty=%v", empty), func(t *testing.T) {
			driver := &shortReuseDriver{memDriver: newMem(t, []byte("{\"a\":1}\n"), vfs.Capabilities(vfs.RandomRead)), empty: empty}
			registry, err := vfs.NewRegistry(driver)
			if err != nil {
				t.Fatal(err)
			}
			scope := memory.NewManager(1 << 20).NewScope()
			defer func() {
				if err := scope.Close(); err != nil {
					t.Error(err)
				}
			}()
			buffers := memory.NewBufferManager(nil)
			binder, err := NewNDJSONBinder(registry, scope, buffers)
			if err != nil {
				t.Fatal(err)
			}
			binding, err := binder.Bind(context.Background(), driver.uri.String(), NDJSONBindOptions{})
			if err != nil {
				t.Fatal(err)
			}
			source, err := NewNDJSONSource(context.Background(), registry, binding, NDJSONScanOptions{}, scope, buffers)
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			driver.enabled = true
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			chunk, ok, err := source.Next(ctx)
			if chunk != nil {
				chunk.Release()
			}
			if err == nil || err == context.DeadlineExceeded || ok {
				t.Fatalf("short read: ok=%v err=%v", ok, err)
			}
			if driver.reads != 1 {
				t.Fatalf("short read retried %d times", driver.reads)
			}
			if scope.Used() != 0 {
				t.Fatalf("managed bytes after short read=%d", scope.Used())
			}
		})
	}
}
