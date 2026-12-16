package local

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/steamwo/fssql/internal/storage/vfs"
)

func TestDeferredVerificationRejectsChangedStage(t *testing.T) {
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
	scope, bm := managed(t, 1<<20)
	handle, err := d.BeginPublish(ctx, intent, func(context.Context, []byte) error { return nil }, scope, bm)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Release()
	data := []byte("original")
	if _, err := handle.Write(ctx, data); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	sealed, err := handle.(vfs.DeferredStageVerifier).SealForPublish(ctx, vfs.WriteEvidence{Size: int64(len(data)), Checksum: hex.EncodeToString(sum[:])})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(handle.(*localPublishHandle).stage, []byte("modified"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Publish(ctx, sealed); !errors.Is(err, vfs.ErrInvalidSealedObject) {
		t.Fatalf("publish error = %v", err)
	}
	if _, err := os.Stat(final); !errors.Is(err, os.ErrNotExist) || scope.Used() != 0 {
		t.Fatalf("final stat = %v, managed bytes = %d", err, scope.Used())
	}
}
