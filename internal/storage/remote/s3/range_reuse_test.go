package s3

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

// TestReadRangeReuseOwnership 覆盖同作用域标签大小复用、作用域/标签/大小错配及短读时的缓冲所有权。
func TestReadRangeReuseOwnership(t *testing.T) {
	payload := []byte("0123456789")
	d, ts := newTestDriver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var off, end int
		_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &off, &end)
		w.Header().Set("ETag", `"abc"`)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", off, end, len(payload)))
		body := payload[off : end+1]
		if off == 6 { // offset=6、Length=4（bytes 6-9/10）但正文仅 2 字节的短读场景。
			body = []byte("67")
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(body)
	}))
	defer ts.Close()
	u, _ := vfs.ParseURI("s3://bucket/key")
	mgr := memory.NewManager(64)
	scope, other, bm := mgr.NewScope(), memory.NewManager(64).NewScope(), memory.NewBufferManager(nil)
	reuse, err := bm.Allocate(scope, memory.TagParquetRange, 4)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	res, err := d.ReadRange(ctx, vfs.RangeRequest{URI: u, Offset: 2, Length: 4, Tag: memory.TagParquetRange, Reuse: reuse}, scope, bm)
	if err != nil || res.Buffer != reuse || string(res.Buffer.Bytes()) != "2345" {
		t.Fatalf("同作用域标签大小应复用: buf=%p err=%v", res.Buffer, err)
	}
	res, err = d.ReadRange(ctx, vfs.RangeRequest{URI: u, Offset: 2, Length: 4, Tag: memory.TagParquetRange, Reuse: reuse}, other, bm)
	if err != nil || res.Buffer == reuse { // 作用域错配不复用。
		t.Fatalf("作用域错配不应复用: err=%v", err)
	}
	res.Buffer.Release()
	// 标签错配与大小错配（4 字节复用缓冲请求 2 字节）：均不复用且返回新长度。
	for _, r := range []vfs.RangeRequest{
		{URI: u, Offset: 2, Length: 4, Tag: memory.TagNetworkBuffer, Reuse: reuse},
		{URI: u, Offset: 2, Length: 2, Tag: memory.TagParquetRange, Reuse: reuse},
	} {
		res, err = d.ReadRange(ctx, r, scope, bm)
		if err != nil || res.Buffer == reuse || res.Buffer.Len() != int(r.Length) {
			t.Fatalf("错配不应复用: len=%d err=%v", res.Buffer.Len(), err)
		}
		res.Buffer.Release()
	}
	if scope.Used() != 4 || reuse.Len() != 4 {
		t.Fatalf("错配调用影响旧缓冲: used=%d len=%d", scope.Used(), reuse.Len())
	}
	if _, err := d.ReadRange(ctx, vfs.RangeRequest{URI: u, Offset: 6, Length: 4, Tag: memory.TagParquetRange, Reuse: reuse}, scope, bm); !errors.Is(err, vfs.ErrShortRead) {
		t.Fatalf("复用短读应报 ErrShortRead: %v", err)
	}
	if scope.Used() != 4 { // 复用缓冲短读后仍归调用方。
		t.Fatalf("复用缓冲短读后所有权丢失: used=%d", scope.Used())
	}
	reuse.Release()
	if _, err := d.ReadRange(ctx, vfs.RangeRequest{URI: u, Offset: 6, Length: 4, Tag: memory.TagParquetRange}, scope, bm); !errors.Is(err, vfs.ErrShortRead) {
		t.Fatalf("非复用短读应报 ErrShortRead: %v", err)
	}
	if mgr.Used() != 0 || other.Used() != 0 {
		t.Fatalf("存在内存泄漏: mgr=%d other=%d", mgr.Used(), other.Used())
	}
}
