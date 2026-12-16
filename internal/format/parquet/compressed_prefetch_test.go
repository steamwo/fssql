package parquet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/fileset"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

type copyPrefetchDriver struct {
	*runtimeBindDriver
	data                []byte
	mu                  sync.Mutex
	calls, active, peak int
	fault               string
	started             chan struct{}
}

func BenchmarkCompressedCopyRead(b *testing.B) {
	for _, prefetch := range []bool{false, true} {
		b.Run(fmt.Sprintf("prefetch=%v", prefetch), func(b *testing.B) {
			data := make([]byte, 8<<20)
			d := &copyPrefetchDriver{data: data}
			uri, _ := vfs.ParseURI("s3://test/benchmark")
			scope := memory.NewManager(64 << 20).NewScope()
			defer scope.Close()
			bm := memory.NewBufferManager(nil)
			b.ReportAllocs()
			b.SetBytes(int64(len(data) - 4))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c := &ColumnCursor{driver: d, uri: uri, identity: vfs.ObjectIdentity{ETag: "frozen"}, scope: scope, bm: bm, offset: 4, end: int64(len(data))}
				if prefetch {
					c.startCopyPrefetch(context.Background())
				}
				for offset := int64(4); offset < c.end; {
					size := min(int64(170<<10), c.end-offset)
					if c.copyPrefetch != nil {
						cached, err := c.copyPrefetch.bytes(offset)
						if err != nil {
							b.Fatal(err)
						}
						if int64(len(cached)) >= size {
							offset += size
							continue
						}
					}
					buf, err := c.readRange(context.Background(), offset, size, memory.TagParquetCompressed)
					if err != nil {
						b.Fatal(err)
					}
					buf.Release()
					offset += size
				}
				c.Close()
			}
		})
	}
}

func (d *copyPrefetchDriver) Scheme() string { return "s3" }
func (d *copyPrefetchDriver) ReadRange(ctx context.Context, r vfs.RangeRequest, s *memory.Scope, bm *memory.BufferManager) (vfs.RangeResult, error) {
	d.mu.Lock()
	d.calls++
	d.active++
	d.peak = max(d.peak, d.active)
	call := d.calls
	if d.started != nil && call == 2 {
		close(d.started)
	}
	d.mu.Unlock()
	defer func() { d.mu.Lock(); d.active--; d.mu.Unlock() }()
	if d.started != nil && call <= 2 {
		select {
		case <-d.started:
		case <-ctx.Done():
			return vfs.RangeResult{}, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return vfs.RangeResult{}, err
	}
	if r.Offset < 4 || r.Length > int64(len(d.data))-r.Offset || r.Expected == nil {
		return vfs.RangeResult{}, errors.New("unsafe COPY range")
	}
	if d.fault == "changed" && r.Offset >= 4+copyReadWindow {
		return vfs.RangeResult{}, vfs.ErrObjectChanged
	}
	if d.fault == "budget" && call <= 2 {
		return vfs.RangeResult{}, memory.ErrLimitExceeded
	}
	n := int(r.Length)
	if d.fault == "short" {
		n--
	}
	b, err := bm.Allocate(s, r.Tag, n)
	if err != nil {
		return vfs.RangeResult{}, err
	}
	copy(b.Bytes(), d.data[r.Offset:r.Offset+int64(n)])
	return vfs.RangeResult{Buffer: b}, nil
}

func TestCompressedCopyPrefetch(t *testing.T) {
	const pages = 85
	body := bytes.Repeat([]byte{7}, 50003)
	header := cursorDataPageHeader(1, len(body), EncodingPlain)
	data := []byte("PAR1")
	for i := 0; i < pages; i++ {
		data = append(data, header...)
		data = append(data, body...)
	}
	for _, fault := range []string{"none", "low", "budget", "pressure", "changed", "short", "callback", "cancel"} {
		t.Run(fault, func(t *testing.T) {
			payload, input, pageCount := body, data, pages
			limit := int64(64 << 20)
			if fault == "low" {
				limit = 2 << 20
			}
			if fault == "pressure" {
				limit, pageCount = 4<<20, 3
				payload = bytes.Repeat([]byte{7}, 1400<<10)
				input = []byte("PAR1")
				for i := 0; i < pageCount; i++ {
					input = append(input, cursorDataPageHeader(1, len(payload), EncodingPlain)...)
					input = append(input, payload...)
				}
			}
			scope := memory.NewManager(limit).NewScope()
			defer scope.Close()
			d := &copyPrefetchDriver{data: input, fault: fault}
			if fault == "none" {
				d.started = make(chan struct{})
			}
			registry, err := vfs.NewRegistry(d)
			if err != nil {
				t.Fatal(err)
			}
			cache, _ := NewMetadataCache(1)
			binder, err := NewSourceBinder(registry, cache, scope, memory.NewBufferManager(nil))
			if err != nil {
				t.Fatal(err)
			}
			uri, _ := vfs.ParseURI("s3://test/copy.parquet")
			m := &ColumnMetaData{Type: TypeInt32, NumValues: int64(pageCount), DataPageOffset: 4, TotalCompressedSize: int64(len(input) - 4)}
			f := &CompressedFile{binder: binder, file: fileset.FileSnapshot{URI: uri, Identity: vfs.ObjectIdentity{ETag: "frozen", Size: int64(len(data))}}, schema: &SchemaTree{Leaves: []*SchemaNode{optionalInt32Leaf()}}, Metadata: FileMetaData{RowGroups: []RowGroup{{Columns: []ColumnChunk{{MetaData: m}}}}}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls := 0
			callbackErr := errors.New("callback")
			err = f.VisitColumn(ctx, 0, 0, func(_ PageHeader, b []byte) error {
				calls++
				if !bytes.Equal(b, payload) {
					t.Fatal("cross-window page changed")
				}
				if fault == "pressure" {
					frame, e := binder.bm.Allocate(scope, memory.TagExportBuffer, len(b)+32)
					if e != nil {
						return e
					}
					frame.Release()
				}
				if fault == "callback" {
					return callbackErr
				}
				if fault == "cancel" {
					cancel()
				}
				return nil
			})
			wantErr := map[string]error{"changed": vfs.ErrObjectChanged, "short": vfs.ErrShortRead, "callback": callbackErr, "cancel": context.Canceled}[fault]
			if wantErr != nil {
				if !errors.Is(err, wantErr) {
					t.Fatalf("error=%v want=%v", err, wantErr)
				}
			} else if err != nil || calls != pageCount {
				t.Fatalf("pages=%d error=%v", calls, err)
			}
			if fault == "none" && (d.peak != 2 || d.calls != 5) {
				t.Fatalf("peak=%d requests=%d", d.peak, d.calls)
			}
			if scope.Used() != 0 {
				t.Fatalf("managed leak=%d", scope.Used())
			}
		})
	}
}
