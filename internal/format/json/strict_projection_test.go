package json

import (
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
)

func TestStrictProjectionValidatesWithoutPayload(t *testing.T) {
	fields := []types.StructField{
		{Name: "id", Type: types.LogicalType{ID: types.BigInt}},
		{Name: "count", Type: types.LogicalType{ID: types.Double}},
		{Name: "name", Type: types.LogicalType{ID: types.Varchar}},
	}
	projection, err := NewProjectedPathSet("id")
	if err != nil {
		t.Fatal(err)
	}
	valid := []byte("{\"id\":4,\"count\":12.5,\"name\":\"" + strings.Repeat("data", 4096) + "\"}")
	scope := memory.NewManager(4096).NewScope() // Too small to retain all VARCHAR payloads.
	bm := memory.NewBufferManager(nil)
	for _, validateOnly := range []bool{false, true} {
		policy := recordDecodePolicy{strictSchema: true, preserveWholeNumbers: true, validateOnly: validateOnly}
		chunk, err := decodeRecordsWithPolicy([][]byte{valid, valid}, fields, projection, scope, bm, policy)
		if err != nil || chunk.Cardinality != 2 {
			t.Fatalf("validation-only=%v: chunk=%v error=%v", validateOnly, chunk, err)
		}
		if validateOnly {
			if len(chunk.Columns) != 0 {
				t.Fatal("count-only retained payload columns")
			}
		} else {
			id, ok := chunk.Columns[0].Int64(1)
			if id != 4 || !ok || chunk.Columns[1].IsValid(1) || chunk.Columns[2].IsValid(1) {
				t.Fatal("projected values or unselected placeholders changed")
			}
		}
		chunk.Release()
		for _, tc := range []struct{ record, expected string }{
			{`{"id":1,"count":9007199254740993,"name":"ok"}`, "cannot be represented exactly"},
			{`{"id":1,"count":1e309,"name":"ok"}`, "invalid DOUBLE"},
			{`{"id":1,"count":1,"name":"\ud801"}`, "surrogate"},
			{`{"id":1,"count":1}`, "missing field"},
			{`{"id":1,"count":1,"name":"ok","\u0069d":2}`, "duplicate field"},
		} {
			c, err := decodeRecordsWithPolicy([][]byte{[]byte(tc.record)}, fields, projection, scope, bm, policy)
			if err == nil || !strings.Contains(err.Error(), tc.expected) || c != nil {
				t.Errorf("validation-only=%v: record=%s error=%v, want %q", validateOnly, tc.record, err, tc.expected)
			}
		}
	}
	if scope.Used() != 0 {
		t.Fatalf("managed leak=%d", scope.Used())
	}
}
