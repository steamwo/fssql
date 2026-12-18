package objectview

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

type readAheadFixture struct {
	vfs.Driver
	data            []byte
	requests        []vfs.RangeRequest
	rejectOversized bool
}

func (d *readAheadFixture) ReadRange(_ context.Context, req vfs.RangeRequest, s *memory.Scope, bm *memory.BufferManager) (vfs.RangeResult, error) {
	d.requests = append(d.requests, req)
	if d.rejectOversized && req.Length > bufferBytes {
		return vfs.RangeResult{}, memory.ErrLimitExceeded
	}
	if req.Expected == nil || req.Expected.ETag != "frozen" {
		return vfs.RangeResult{}, vfs.ErrObjectChanged
	}
	buf, err := bm.Allocate(s, req.Tag, int(req.Length))
	if err != nil {
		return vfs.RangeResult{}, err
	}
	copy(buf.Bytes(), d.data[req.Offset:req.Offset+req.Length])
	return vfs.RangeResult{Buffer: buf}, nil
}

func TestRangeStreamCoalescesSmallReadsAfterCompressedMagic(t *testing.T) {
	data := bytes.Repeat([]byte("sample"), 100_000)
	for _, constrained := range []bool{false, true} {
		name := "coalesced"
		if constrained {
			name = "memory_fallback"
		}
		t.Run(name, func(t *testing.T) {
			d := &readAheadFixture{data: data, rejectOversized: constrained}
			scope := memory.NewManager(2 << 20).NewScope()
			r := &rangeStream{ctx: context.Background(), driver: d, size: int64(len(data)), identity: vfs.ObjectIdentity{ETag: "frozen"},
				scope: scope, buffers: memory.NewBufferManager(nil)}
			t.Cleanup(func() {
				_ = r.Close()
				if err := scope.Close(); err != nil {
					t.Error(err)
				}
			})
			var magic [4]byte
			if _, err := io.ReadFull(r, magic[:]); err != nil {
				t.Fatal(err)
			}
			if len(d.requests) != 1 || d.requests[0].Length != 4 || scope.Used() != 0 {
				t.Fatalf("plain magic probe: requests=%v bytes=%d", d.requests, scope.Used())
			}
			r.enableReadAhead()
			var out []byte
			var buf [4096]byte
			for {
				n, err := r.Read(buf[:])
				out = append(out, buf[:n]...)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if !bytes.Equal(out, data[4:]) || scope.Used() != 0 {
				t.Fatal("read differs or managed range leaked")
			}
			if !constrained && len(d.requests) != 4 {
				t.Fatalf("want 4 exact requests, got %d", len(d.requests))
			}
			if constrained && (len(d.requests) < 3 || d.requests[1].Length != compressedRangeReadAheadBytes || d.requests[2].Offset != 4 || d.requests[2].Length != 4096) {
				t.Fatal("expected one failed large read followed by the previous small-range behavior")
			}
		})
	}
}

func TestRangeStreamEarlyCloseReleasesReadAhead(t *testing.T) {
	d := &readAheadFixture{data: make([]byte, 1<<20)}
	scope := memory.NewManager(2 << 20).NewScope()
	defer func() {
		if err := scope.Close(); err != nil {
			t.Error(err)
		}
	}()
	r := &rangeStream{ctx: context.Background(), driver: d, size: int64(len(d.data)), identity: vfs.ObjectIdentity{ETag: "frozen"}, scope: scope, buffers: memory.NewBufferManager(nil)}
	r.enableReadAhead()
	if _, err := r.Read(make([]byte, 4)); err != nil {
		t.Fatal(err)
	}
	if scope.Used() != compressedRangeReadAheadBytes {
		t.Fatalf("managed read-ahead=%d", scope.Used())
	}
	if err := r.Close(); err != nil || scope.Used() != 0 {
		t.Fatalf("close=%v managed=%d", err, scope.Used())
	}
	if _, err := r.Read(make([]byte, 4)); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("read after close=%v", err)
	}
}
