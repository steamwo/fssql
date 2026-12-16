package local

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

func TestPublishReusesPhysicalVerificationUnderWriteGuard(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	d, err := NewDriver(root)
	if err != nil {
		t.Fatal(err)
	}
	final := filepath.Join(root, "out")
	intent, err := d.PlanPublish(ctx, mustURI(t, final), "0123456789abcdef0123456789abcdef", vfs.PublishStrict)
	if err != nil {
		t.Fatal(err)
	}
	scope, _ := managed(t, 1<<20)
	allocations := 0
	bm := memory.NewBufferManager(func(n int) ([]byte, error) { allocations++; return make([]byte, n), nil })
	var owner []byte
	handle, err := d.BeginPublish(ctx, intent, func(_ context.Context, b []byte) error { owner = append([]byte(nil), b...); return nil }, scope, bm)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Release()
	data := []byte("physical verification")
	if _, err := handle.Write(ctx, data); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	s, err := handle.(vfs.DeferredStageVerifier).SealForPublish(ctx, vfs.WriteEvidence{Size: int64(len(data)), Checksum: hex.EncodeToString(sum[:])})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Publish(ctx, s); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(final, data, 0600); err == nil {
		t.Fatal("verified inode allowed writes")
	}
	for i := 0; i < 3; i++ {
		if _, err := handle.Verify(ctx, s, true); err != nil {
			t.Fatal(err)
		}
	}
	if allocations != 1 {
		t.Fatalf("physical verification buffers=%d, want 1", allocations)
	}
	moved := filepath.Join(root, "moved")
	if err := os.Rename(final, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(final, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Verify(ctx, s, true); !errors.Is(err, vfs.ErrPublishConflict) {
		t.Fatalf("replacement error=%v", err)
	}
	if err := os.Remove(final); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(moved, final); err != nil {
		t.Fatal(err)
	}
	if err := handle.Release(); err != nil {
		t.Fatal(err)
	}
	// A resumed handle must not inherit process-local proof, even for identical bytes.
	resumed, err := d.ResumePublish(ctx, intent, owner, &s, scope, bm)
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Release()
	if _, err := resumed.Verify(ctx, s, true); err != nil {
		t.Fatal(err)
	}
	if allocations != 2 {
		t.Fatalf("recovery did not verify physical bytes: %d", allocations)
	}
	if err := os.WriteFile(final, []byte("corrupted verification"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := resumed.Verify(ctx, s, true); !errors.Is(err, vfs.ErrPublishConflict) {
		t.Fatalf("corruption error=%v", err)
	}
	if scope.Used() != 0 {
		t.Fatalf("managed leak=%d", scope.Used())
	}
}

func BenchmarkPublishedVerification(b *testing.B) {
	ctx := context.Background()
	root := b.TempDir()
	d, err := NewDriver(root)
	if err != nil {
		b.Fatal(err)
	}
	uri, err := vfs.ParseURI("file:///" + filepath.ToSlash(filepath.Join(root, "output")))
	if err != nil {
		b.Fatal(err)
	}
	intent, err := d.PlanPublish(ctx, uri, "0123456789abcdef0123456789abcdef", vfs.PublishStrict)
	if err != nil {
		b.Fatal(err)
	}
	scope := memory.NewManager(4 << 20).NewScope()
	defer scope.Close()
	bm := memory.NewBufferManager(nil)
	var owner []byte
	h, err := d.BeginPublish(ctx, intent, func(_ context.Context, p []byte) error { owner = append([]byte(nil), p...); return nil }, scope, bm)
	if err != nil {
		b.Fatal(err)
	}
	defer h.Release()
	data := bytes.Repeat([]byte{7}, 32<<20)
	sum := sha256.Sum256(data)
	if _, err := h.Write(ctx, data); err != nil {
		b.Fatal(err)
	}
	s, err := h.(vfs.DeferredStageVerifier).SealForPublish(ctx, vfs.WriteEvidence{Size: int64(len(data)), Checksum: hex.EncodeToString(sum[:])})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := h.Publish(ctx, s); err != nil {
		b.Fatal(err)
	}
	r, err := d.ResumePublish(ctx, intent, owner, &s, scope, bm)
	if err != nil {
		b.Fatal(err)
	}
	defer r.Release()
	for _, tc := range []struct {
		name   string
		handle vfs.PublishHandle
	}{{"physical", r}, {"guarded", h}} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := tc.handle.Verify(ctx, s, true); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
