package parquet

import (
	"context"
	"math"
	"testing"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/format/scan"
)

func TestMultifileMetadataStatsUseRootOrdinalAndPerFileTimestampUnit(t *testing.T) {
	rootCount, childCount := int32(3), int32(2)
	i64, required := TypeInt64, Required
	timestamp := func(unit TimeUnit) *LogicalType {
		return &LogicalType{Kind: LogicalTimestamp, Timestamp: &TimestampLogical{Unit: unit, IsAdjustedToUTC: true}}
	}
	file := func(unit TimeUnit, ts, qty int64) []byte {
		schema := []SchemaElement{
			{Name: "schema", NumChildren: &rootCount},
			{Name: "info", NumChildren: &childCount, Repetition: &required},
			{Name: "ts", Type: &i64, Repetition: &required},
			{Name: "unused", Type: &i64, Repetition: &required},
			{Name: "ts", Type: &i64, Repetition: &required, Logical: timestamp(unit)},
			{Name: "qty", Type: &i64, Repetition: &required},
		}
		zero := int64(0)
		column := func(value int64, path ...string) ColumnChunk {
			return ColumnChunk{MetaData: &ColumnMetaData{Type: i64, Encodings: []Encoding{EncodingPlain}, NumValues: 1, PathInSchema: path, Statistics: &Statistics{MinValue: i64b(value), MaxValue: i64b(value), NullCount: &zero}}}
		}
		meta := FileMetaData{Version: 1, Schema: schema, NumRows: 1, RowGroups: []RowGroup{{NumRows: 1, Columns: []ColumnChunk{
			column(-100, "info", "ts"), column(-200, "info", "unused"), column(ts, "ts"), column(qty, "qty"),
		}}}}
		encoded, err := EncodeFileMetaData(meta)
		if err != nil {
			t.Fatal(err)
		}
		return parquetFile(encoded)
	}
	d := newBindDriver(t, map[string][]byte{
		"mem://x/a.parquet": file(UnitMillis, 2_000, 11),
		"mem://x/b.parquet": file(UnitMicros, 1_500_000, 19),
	})
	ctx := context.Background()
	binder, _, scope := newTestBinder(t, d)
	defer func() {
		if err := scope.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	binding, err := binder.Bind(ctx, "mem://x/*.parquet", SourceBindOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ts := binding.Schema().Fields[1].Type
	bigint := types.LogicalType{ID: types.BigInt}
	s, ok, err := NewMetadataStatsSource(ctx, RuntimeSourceConfig{Binder: binder, Pattern: "mem://x/*.parquet", ExpectedFingerprint: binding.Fingerprint()}, []StatsRequest{
		{ColumnIndex: 1, Kind: StatsMin, OutputType: ts},
		{ColumnIndex: 1, Kind: StatsMax, OutputType: ts},
		{ColumnIndex: 2, Kind: StatsMax, OutputType: bigint},
	})
	if err != nil || !ok {
		t.Fatalf("stats accepted=%v err=%v", ok, err)
	}
	chunk, ok, err := s.Next(ctx)
	if err != nil || !ok {
		t.Fatalf("stats next=%v err=%v", ok, err)
	}
	defer chunk.Release()
	for i, want := range []int64{1_500_000, 2_000_000, 19} {
		if got, valid := chunk.Columns[i].Int64(0); !valid || got != want {
			t.Errorf("column %d: got %d/%v, want %d", i, got, valid, want)
		}
	}
}

func TestMultifileRowGroupPruningUsesExactPathAndTimestampUnit(t *testing.T) {
	n, child := int32(2), int32(1)
	i64, required, millis := TypeInt64, Required, ConvertedTimestampMillis
	tree, err := BuildSchemaTree([]SchemaElement{
		{Name: "schema", NumChildren: &n},
		{Name: "info", NumChildren: &child, Repetition: &required},
		{Name: "ts", Type: &i64, Repetition: &required, Converted: &millis},
		{Name: "ts", Type: &i64, Repetition: &required, Converted: &millis},
	})
	if err != nil {
		t.Fatal(err)
	}
	zero := int64(0)
	meta := func(lower, upper int64, path ...string) ColumnChunk {
		return ColumnChunk{MetaData: &ColumnMetaData{Type: i64, PathInSchema: path, Statistics: &Statistics{MinValue: i64b(lower), MaxValue: i64b(upper), NullCount: &zero}}}
	}
	rg := RowGroup{NumRows: 2, Columns: []ColumnChunk{meta(10, 100, "info", "ts"), meta(1_000, 2_000, "ts")}}
	f := scan.Filter{Column: "ts", ColumnPath: []string{"ts"}, Op: scan.GreaterEqual, Value: scan.Literal{Type: tree.Root.Children[1].Logical, Int64: 1_500_000}}
	if got := EvaluateRowGroup(tree, rg, []scan.Filter{f}).Truth; got != scan.MaybeTrue {
		t.Fatalf("overlapping group was not retained: %v", got)
	}
	f.Value.Int64 = 2_000_001
	if got := EvaluateRowGroup(tree, rg, []scan.Filter{f}).Truth; got != scan.AlwaysFalse {
		t.Fatalf("disjoint group was not pruned: %v", got)
	}
	rg.Columns[1] = meta(1_000, math.MaxInt64/1000+1, "ts")
	if got := EvaluateRowGroup(tree, rg, []scan.Filter{f}).Truth; got != scan.MaybeTrue {
		t.Fatalf("overflowing statistics must not prune: %v", got)
	}
}
