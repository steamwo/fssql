package json

import (
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
)

func BenchmarkStrictJSONProjectedScalar(b *testing.B) {
	fields := []types.StructField{
		{Name: "id", Type: types.LogicalType{ID: types.BigInt}},
		{Name: "payload", Type: types.LogicalType{ID: types.Varchar}},
	}
	record := []byte("{\"id\":42,\"payload\":\"" + strings.Repeat("payload", 64) + "\"}")
	records := make([][]byte, 1024)
	for i := range records {
		records[i] = record
	}
	projection, _ := NewProjectedPathSet("id")
	scope := memory.NewManager(16 << 20).NewScope()
	bm := memory.NewBufferManager(nil)
	policy := recordDecodePolicy{strictSchema: true, preserveWholeNumbers: true}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		chunk, err := decodeRecordsWithPolicy(records, fields, projection, scope, bm, policy)
		if err != nil {
			b.Fatal(err)
		}
		chunk.Release()
	}
}
