package csv

import (
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
)

func TestStrictCSVProjectionValidatesWithoutPayload(t *testing.T) {
	schema := []types.LogicalType{{ID: types.BigInt}, {ID: types.Varchar}, {ID: types.DateType}}
	input := []byte("9," + strings.Repeat("text", 4096) + ",31/12/2026\n")
	scope := memory.NewManager(4096).NewScope()
	buffers := memory.NewBufferManager(nil)
	for _, countOnly := range []bool{false, true} {
		opts := DecodeOptions{Final: true, validateAll: true, validateOnly: countOnly, Projection: []int{0}, DateFormat: "%d/%m/%Y"}
		chunk, consumed, err := DecodeChunk(input, schema, opts, scope, buffers)
		if err != nil || chunk == nil || chunk.Cardinality != 1 || consumed != len(input) {
			t.Fatalf("countOnly=%v: chunk=%v consumed=%d err=%v", countOnly, chunk, consumed, err)
		}
		if countOnly {
			if len(chunk.Columns) != 0 {
				t.Fatal("strict COUNT allocated payload columns")
			}
		} else if id, valid := chunk.Columns[0].Int64(0); id != 9 || !valid || chunk.Columns[1].IsValid(0) || chunk.Columns[2].IsValid(0) {
			t.Fatal("strict projection changed its output")
		}
		chunk.Release()
		for _, record := range []string{"9,item,31/02/2026\n", "wrong,item,31/12/2026\n", "9,\"unterminated"} {
			if _, _, err := DecodeChunk([]byte(record), schema, opts, scope, buffers); err == nil {
				t.Errorf("countOnly=%v must still reject %q", countOnly, record)
			}
		}
	}
	if scope.Used() != 0 {
		t.Fatalf("managed leak=%d", scope.Used())
	}
}
