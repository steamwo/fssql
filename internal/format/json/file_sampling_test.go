package json

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/storage/local"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

func TestTextGlobMergesBoundedSchemasAcrossFiles(t *testing.T) {
	ctx := context.Background()
	for _, ndjson := range []bool{false, true} {
		name := "json"
		if ndjson {
			name = "ndjson"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			first := "{\"id\":11,\"n\":null,\"nested\":{\"x\":1}}"
			second := "{\"id\":22,\"n\":2.5,\"nested\":{\"y\":true},\"later\":\"present\"}"
			blank := "  \r\n"
			if !ndjson {
				first, second, blank = "["+first+"]", "["+second+"]", " [] \r\n"
			}
			files := map[string]string{"00.txt": "", "01.txt": blank, "02.txt": "\ufeff" + first, "03.txt": second}
			for name, payload := range files {
				if err := os.WriteFile(filepath.Join(root, name), []byte(payload), 0600); err != nil {
					t.Fatal(err)
				}
			}
			driver, err := local.NewDriver(root)
			if err != nil {
				t.Fatal(err)
			}
			reg, err := vfs.NewRegistry(driver)
			if err != nil {
				t.Fatal(err)
			}
			uri, err := local.URIFromPath(filepath.Join(root, "*.txt"))
			if err != nil {
				t.Fatal(err)
			}
			pattern := uri.String()
			manager := memory.NewManager(2 << 20)
			scope := manager.NewScope()
			defer func() {
				if err := scope.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			bm := memory.NewBufferManager(nil)
			var schema InferredSchema
			var sampled, matched int
			var fp string
			if ndjson {
				binder, err := NewNDJSONBinder(reg, scope, bm)
				if err != nil {
					t.Fatal(err)
				}
				binding, err := binder.Bind(ctx, pattern, NDJSONBindOptions{})
				if err != nil {
					t.Fatal(err)
				}
				schema, sampled, matched, fp = binding.Schema(), binding.schemaFiles, binding.MatchedFiles(), binding.Fingerprint()
				source, err := NewNDJSONRuntimeSource(ctx, NDJSONRuntimeSourceConfig{Binder: binder, Pattern: pattern, ExpectedFingerprint: fp})
				if err != nil {
					t.Fatal(err)
				}
				rows := 0
				for {
					chunk, ok, err := source.Next(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if !ok {
						break
					}
					rows += chunk.Cardinality
					chunk.Release()
				}
				if rows != 2 {
					t.Fatalf("rows=%d", rows)
				}
			} else {
				binder, err := NewJSONBinder(reg, scope, bm)
				if err != nil {
					t.Fatal(err)
				}
				binding, err := binder.Bind(ctx, pattern, JSONBindOptions{})
				if err != nil {
					t.Fatal(err)
				}
				schema, sampled, matched, fp = binding.Schema(), binding.schemaFiles, binding.MatchedFiles(), binding.Fingerprint()
				source, err := NewJSONRuntimeSource(ctx, JSONRuntimeSourceConfig{Binder: binder, Pattern: pattern, ExpectedFingerprint: fp, RangeBytes: 1})
				if err != nil {
					t.Fatal(err)
				}
				defer source.Close()
				rows := 0
				for {
					chunk, ok, err := source.Next(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if !ok {
						break
					}
					rows += chunk.Cardinality
					chunk.Release()
				}
				if rows != 2 {
					t.Fatalf("rows=%d", rows)
				}
			}
			if matched != 4 || sampled != 2 || schema.SampleRows != 2 || len(schema.Fields) != 4 {
				t.Fatalf("matched=%d sampled=%d schema=%+v", matched, sampled, schema)
			}
			if schema.Fields[1].Type.ID != types.Double || schema.Fields[3].Name != "later" || len(schema.Fields[2].Type.Fields) != 2 {
				t.Fatalf("cross-file field merge: %+v", schema.Fields)
			}
			if scope.Used() != 0 {
				t.Fatalf("managed sample/scan leak=%d", scope.Used())
			}
		})
	}
}

func TestJSONSampleAndRuntimeRejectArrayTrailingComma(t *testing.T) {
	bad := "[{\"id\":11},]"
	if _, err := FrameJSONRecords([]byte(bad), true, 32); err == nil || !strings.Contains(err.Error(), "trailing comma") {
		t.Fatalf("sample accepted trailing comma: %v", err)
	}
	state := jsonRuntimeFrameState{}
	if _, _, _, _, err := frameRuntimeJSON([]byte("[{\"id\":11},"), false, 1, &state); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := frameRuntimeJSON([]byte(",]"), true, 1, &state); err == nil || !strings.Contains(err.Error(), "trailing comma") {
		t.Fatalf("runtime accepted trailing comma across batches: %v", err)
	}
}

func TestTextGlobSampleBudgetIsSharedAcrossFiles(t *testing.T) {
	ctx, stats := vfs.WithInputStats(context.Background())
	root := t.TempDir()
	for name, payload := range map[string]string{
		"a.txt": "{\"id\":11}",
		"b.txt": "{\"id\":22,\"wide\":\"" + strings.Repeat("b", 120) + "\"}",
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(payload), 0600); err != nil {
			t.Fatal(err)
		}
	}
	driver, err := local.NewDriver(root)
	if err != nil {
		t.Fatal(err)
	}
	reg, err := vfs.NewRegistry(driver)
	if err != nil {
		t.Fatal(err)
	}
	uri, err := local.URIFromPath(filepath.Join(root, "*.txt"))
	if err != nil {
		t.Fatal(err)
	}
	scope := memory.NewManager(2 << 20).NewScope()
	defer func() {
		if err := scope.Close(); err != nil {
			t.Error(err)
		}
	}()
	binder, err := NewJSONBinder(reg, scope, memory.NewBufferManager(nil))
	if err != nil {
		t.Fatal(err)
	}
	const bound = 40
	report, err := binder.InspectSource(ctx, uri.String(), JSONBindOptions{SampleBytes: 12, MaxSampleBytes: bound})
	if err != nil {
		t.Fatal(err)
	}
	if report.MatchedFiles != 2 || report.SchemaFiles != 1 || len(report.Fields()) != 1 || report.Fields()[0].Name != "id" {
		t.Fatalf("report=%+v", report)
	}
	if _, _, _, n := stats.Snapshot(); n > bound {
		t.Fatalf("sample read %d bytes, budget is %d", n, bound)
	}
	if scope.Used() != 0 {
		t.Fatalf("sample retained %d bytes", scope.Used())
	}
}
