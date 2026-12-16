package export

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"io"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
)

type copiedPageSink struct {
	captureSink
	writes int
}

func TestCopiedPageWriteFailure(t *testing.T) {
	for _, limit := range []int64{200, 4096} {
		for _, cancelled := range []bool{false, true} {
			scope := memory.NewManager(limit).NewScope()
			p := &parquetPageWorkspace{scope: scope, bm: memory.NewBufferManager(nil), reuseFrame: true}
			w := &ParquetWriter{sink: &captureSink{short: true}, opts: ParquetWriteOptions{Encryption: &ParquetEncryptionConfig{Algorithm: ParquetAES128GCM, KeyID: "test", Key: make([]byte, 16)}}}
			ctx, cancel := context.WithCancel(context.Background())
			if cancelled {
				cancel()
			}
			_, _, err := w.writeCopiedPage(ctx, p, make([]byte, 20), make([]byte, 160), parquetModuleDataPageHeader, parquetModuleDataPage, 0, 0, 0)
			cancel()
			want := io.ErrShortWrite
			if cancelled {
				want = context.Canceled
			}
			if !errors.Is(err, want) {
				t.Fatalf("limit=%d cancelled=%v error=%v", limit, cancelled, err)
			}
			p.release()
			if scope.Used() != 0 {
				t.Fatalf("managed leak=%d", scope.Used())
			}
		}
	}
}

func (s *copiedPageSink) Write(ctx context.Context, p []byte) (int, error) {
	s.writes++
	return s.captureSink.Write(ctx, p)
}

func TestCopiedPageCoalescesFramesAndFallsBack(t *testing.T) {
	for _, limit := range []int64{200, 4096} {
		scope := memory.NewManager(limit).NewScope()
		p := &parquetPageWorkspace{scope: scope, bm: memory.NewBufferManager(nil), reuseFrame: true}
		sink := &copiedPageSink{}
		key := make([]byte, 16)
		w := &ParquetWriter{sink: sink, opts: ParquetWriteOptions{Encryption: &ParquetEncryptionConfig{Algorithm: ParquetAES128GCM, KeyID: "test", Key: key}}}
		header, body := bytes.Repeat([]byte{1}, 20), bytes.Repeat([]byte{2}, 160)
		hs, total, err := w.writeCopiedPage(context.Background(), p, header, body, parquetModuleDataPageHeader, parquetModuleDataPage, 0, 0, 0)
		if err != nil || hs != 52 || total != 244 || w.offset != 244 {
			t.Fatalf("header=%d total=%d offset=%d error=%v", hs, total, w.offset, err)
		}
		want := 1
		if limit == 200 {
			want = 2
		}
		if sink.writes != want {
			t.Fatalf("limit=%d writes=%d", limit, sink.writes)
		}
		block, _ := aes.NewCipher(key)
		gcm, _ := cipher.NewGCM(block)
		data := sink.buf.Bytes()
		for _, tc := range []struct {
			frame, plain []byte
			module       int8
		}{{data[:hs], header, parquetModuleDataPageHeader}, {data[hs:], body, parquetModuleDataPage}} {
			got, err := gcm.Open(nil, tc.frame[4:16], tc.frame[16:], parquetModuleAAD(w.fileAAD[:], tc.module, 0, 0, 0))
			if err != nil || !bytes.Equal(got, tc.plain) {
				t.Fatalf("module=%d error=%v", tc.module, err)
			}
		}
		p.release()
		if scope.Used() != 0 {
			t.Fatalf("managed leak=%d", scope.Used())
		}
	}
}
