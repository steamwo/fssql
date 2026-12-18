package json

import (
	"context"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

type inferenceCountingDriver struct {
	*memDriver
	stats int
	reads int
}

func (d *inferenceCountingDriver) Stat(ctx context.Context, uri vfs.URI) (vfs.ObjectInfo, error) {
	d.stats++
	return d.memDriver.Stat(ctx, uri)
}

func (d *inferenceCountingDriver) ReadRange(ctx context.Context, req vfs.RangeRequest, scope *memory.Scope, bm *memory.BufferManager) (vfs.RangeResult, error) {
	d.reads++
	return d.memDriver.ReadRange(ctx, req, scope, bm)
}

func TestStatementInferenceReusesSampleAndChecksSnapshot(t *testing.T) {
	for _, name := range []string{"json", "ndjson"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			data := runtimeJSONArray(4)
			if name == "ndjson" {
				data = fixture(4)
			}
			d := &inferenceCountingDriver{memDriver: newMem(t, data, vfs.Capabilities(vfs.RandomRead))}
			reg, err := vfs.NewRegistry(d)
			if err != nil {
				t.Fatal(err)
			}
			scope := memory.NewManager(8 << 20).NewScope()
			defer scope.Close()
			bm := memory.NewBufferManager(nil)
			pattern := d.uri.String()
			bind := func() (fingerprint string, open func(string) error) {
				t.Helper()
				if name == "json" {
					b, _ := NewJSONBinder(reg, scope, bm)
					bound, err := b.BindStatement(ctx, pattern)
					if err != nil {
						t.Fatal(err)
					}
					return bound.Fingerprint(), func(expected string) error {
						scan, err := NewJSONRuntimeSource(ctx, JSONRuntimeSourceConfig{Binder: b, Pattern: pattern, ExpectedFingerprint: expected})
						if scan != nil {
							_ = scan.Close()
						}
						return err
					}
				}
				b, _ := NewNDJSONBinder(reg, scope, bm)
				bound, err := b.BindStatement(ctx, pattern)
				if err != nil {
					t.Fatal(err)
				}
				return bound.Fingerprint(), func(expected string) error {
					_, err := NewNDJSONRuntimeSource(ctx, NDJSONRuntimeSourceConfig{Binder: b, Pattern: pattern, ExpectedFingerprint: expected})
					return err
				}
			}
			fingerprint, open := bind()
			if err := open(fingerprint); err != nil || d.stats != 2 || d.reads != 1 {
				t.Fatalf("runtime open: stats=%d samples=%d err=%v; want 2 identity checks, 1 sample", d.stats, d.reads, err)
			}
			d.data = append(d.data, ' ') // Same URI but different physical identity.
			if err := open(fingerprint); err == nil || d.stats != 3 {
				t.Fatalf("runtime accepted changed source: stats=%d err=%v", d.stats, err)
			}
			reads := d.reads
			if later, _ := bind(); later == fingerprint || d.reads != reads+1 {
				t.Fatalf("new statement did not resample: fingerprint=%s reads=%d", later, d.reads)
			}
			if scope.Used() != 0 {
				t.Fatalf("managed leak: %d", scope.Used())
			}
		})
	}
}

func BenchmarkStatementJSONInferencePair(b *testing.B) {
	ctx := context.Background()
	u, _ := vfs.ParseURI("memjson://dataset/sample.json")
	d := &memDriver{uri: u, caps: vfs.Capabilities(vfs.RandomRead), data: runtimeJSONArray(1024)}
	reg, _ := vfs.NewRegistry(d)
	manager := memory.NewManager(8 << 20)
	bm := memory.NewBufferManager(nil)
	for _, reuse := range []bool{false, true} {
		b.Run(map[bool]string{false: "resample", true: "reuse"}[reuse], func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				scope := manager.NewScope()
				binder, _ := NewJSONBinder(reg, scope, bm)
				for j := 0; j < 2; j++ {
					var err error
					if reuse {
						_, err = binder.BindStatement(ctx, u.String())
					} else {
						_, err = binder.Bind(ctx, u.String(), JSONBindOptions{})
					}
					if err != nil {
						b.Fatal(err)
					}
				}
				if err := scope.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
