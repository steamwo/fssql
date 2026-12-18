package parquet

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/format/scan"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

func TestParquetFloatPruningRequiresKnownNaNAbsence(t *testing.T) {
	for _, tc := range []struct {
		name     string
		physical PhysicalType
		logical  types.LogicalTypeID
		bits     func(float64) []byte
	}{
		{"float", TypeFloat, types.Float, func(value float64) []byte {
			var b [4]byte
			binary.LittleEndian.PutUint32(b[:], math.Float32bits(float32(value)))
			return b[:]
		}},
		{"double", TypeDouble, types.Double, func(value float64) []byte {
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], math.Float64bits(value))
			return b[:]
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, required := int32(1), Required
			typ := types.LogicalType{ID: tc.logical}
			tree, err := BuildSchemaTree([]SchemaElement{{Name: "schema", NumChildren: &n}, {Name: "x", Repetition: &required, Type: &tc.physical}})
			if err != nil {
				t.Fatal(err)
			}
			payload := append(tc.bits(1), tc.bits(math.NaN())...)
			header, err := EncodePageHeader(PageHeader{Type: PageData, UncompressedPageSize: int32(len(payload)), CompressedPageSize: int32(len(payload)), Data: &DataPageHeader{NumValues: 2, Encoding: EncodingPlain, DefinitionLevelEncoding: EncodingRLE, RepetitionLevelEncoding: EncodingRLE}})
			if err != nil {
				t.Fatal(err)
			}
			data := append(header, payload...)
			zero, one, minus := int64(0), int64(1), int64(-1)
			stats := &Statistics{MinValue: tc.bits(1), MaxValue: tc.bits(1), NullCount: &zero, NaNCount: &one}
			rg := RowGroup{NumRows: 2, Columns: []ColumnChunk{{MetaData: &ColumnMetaData{Type: tc.physical, Codec: CodecUncompressed, NumValues: 2, TotalCompressedSize: int64(len(data)), PathInSchema: []string{"x"}, Statistics: stats}}}}
			filter := scan.Filter{ColumnPath: []string{"x"}, Op: scan.GreaterThan, Value: scan.Literal{Type: typ, Float64: 2}}
			for _, count := range []*int64{&one, nil, &minus} {
				stats.NaNCount = count
				if result := EvaluateRowGroup(tree, rg, []scan.Filter{filter}); result.Truth != scan.MaybeTrue {
					t.Fatalf("possible NaNs were pruned: %+v", result)
				}
			}
			stats.NaNCount = &zero
			if result := EvaluateRowGroup(tree, rg, []scan.Filter{filter}); result.Truth != scan.AlwaysFalse {
				t.Fatalf("finite bounds were not usable: %+v", result)
			}
			stats.NaNCount = &one
			scope := memory.NewManager(1 << 20).NewScope()
			defer func() {
				if err := scope.Close(); err != nil {
					t.Error(err)
				}
			}()
			u, _ := vfs.ParseURI("mem://x/data.parquet")
			scanner, err := NewRowGroupScanner(&recordingDriver{data: data}, u, vfs.ObjectIdentity{}, tree, rg, nil, []scan.Filter{filter}, scope, memory.NewBufferManager(nil), 16)
			if err != nil {
				t.Fatal(err)
			}
			defer scanner.Close()
			chunk, err := scanner.Next(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer chunk.Release()
			if chunk.Cardinality != 1 {
				t.Fatalf("got %d rows, want the NaN only", chunk.Cardinality)
			}
			var v float64
			var valid bool
			if tc.logical == types.Float {
				raw, ok := chunk.Columns[0].Float32(0)
				v, valid = float64(raw), ok
			} else {
				v, valid = chunk.Columns[0].Float64(0)
			}
			if !valid || !math.IsNaN(v) {
				t.Fatalf("got %v, valid=%v", v, valid)
			}
			if extra, err := scanner.Next(context.Background()); !errors.Is(err, io.EOF) {
				if extra != nil {
					extra.Release()
				}
				t.Fatalf("expected EOF, got %v", err)
			}
		})
	}
}
