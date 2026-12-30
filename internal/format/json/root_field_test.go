package json

import (
	"fmt"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
)

// TestRootFieldDecoderReuse 复用同一解码器连续解析多批记录，覆盖根字段缓存与两遍解析边界。
func TestRootFieldDecoderReuse(t *testing.T) {
	schema := []types.StructField{
		{Name: "id", Type: types.LogicalType{ID: types.BigInt}},
		{Name: "v", Type: types.LogicalType{ID: types.BigInt}},
		{Name: "q\"name", Type: types.LogicalType{ID: types.BigInt}},
		{Name: "bs\\name", Type: types.LogicalType{ID: types.BigInt}},
		{Name: "ctrl\nname", Type: types.LogicalType{ID: types.BigInt}},
		{Name: "items", Type: types.NewList(types.LogicalType{ID: types.BigInt})},
		{Name: "tags", Type: types.NewList(types.NewStruct(types.StructField{Name: "x", Type: types.LogicalType{ID: types.BigInt}}))},
	}
	wideSchema := make([]types.StructField, 12)
	for i := range wideSchema {
		wideSchema[i] = types.StructField{Name: fmt.Sprintf("c%02d", i), Type: types.LogicalType{ID: types.BigInt}}
	}
	scope := memory.NewManager(32 << 20).NewScope()
	bm := memory.NewBufferManager(nil)
	defer func() {
		if scope.Used() != 0 {
			t.Errorf("托管内存未回收: %d", scope.Used())
		}
	}()
	var dec, wideDec recordBatchDecoder
	defer func() { dec.close(); wideDec.close() }()
	proj, err := NewProjectedPathSet("id", "items", "tags")
	if err != nil {
		t.Fatal(err)
	}
	run := func(b *recordBatchDecoder, sc []types.StructField, pr ProjectedPathSet, recs []string) (*vector.DataChunk, error) {
		raws := make([][]byte, len(recs))
		for i := range recs {
			raws[i] = []byte(recs[i])
		}
		return b.decode(raws, sc, pr, scope, bm, recordDecodePolicy{})
	}
	mustOK := func(c *vector.DataChunk, err error) *vector.DataChunk {
		t.Helper()
		if err != nil {
			t.Fatalf("预期成功却报错: %v", err)
		}
		return c
	}
	mustBad := func(c *vector.DataChunk, err error) {
		t.Helper()
		if err == nil {
			c.Release()
			t.Fatal("预期报错却成功")
		}
	}
	// 小表连续多批：正序、逆序、空对象、未知字段与合法特殊键。
	for r := 0; r < 2; r++ {
		c := mustOK(run(&dec, schema, proj, []string{
			`{"id":1,"v":2,"q\"name":3,"bs\\name":4,"ctrl\nname":5,"items":[1,2,3],"tags":[{"x":7}]}`,
			`{"tags":[{"x":8}],"items":[],"ctrl\nname":6,"q\"name":7,"id":9,"unknown":[1,{"k":"v"}]}`,
			`{}`,
		}))
		if c.Columns[0].IsValid(2) {
			t.Fatal("空对象 id 应为 NULL")
		}
		if e, ok := c.Columns[5].ListEntry(0); !ok || e.Length != 3 {
			t.Fatalf("items 两遍长度不符: %+v", e)
		}
		c.Release()
	}
	// 小表：重复字段（含普通+转义混写）、特殊模式名非法写法、尾逗号与未知字段坏语法。
	for _, rec := range []string{
		`{"id":1,"id":2}`, `{"id":1,"items":[],"\u0069d":3}`,
		`{"q"name":1}`, `{"bs\qname":1}`, "{\"ctrl\nname\":1}", "{\"ctrl\tname\":1}",
		`{"id":1,}`, `{"id":1} extra`, `{"unknown":[1,],"id":2}`, `{"tags":[{"x":1,"x":2}]}`,
	} {
		mustBad(run(&dec, schema, proj, []string{rec}))
	}
	// 宽表（>8 列哈希索引）：同一解码器连续乱序与转义键，逐行核对 c00=0、20、30。
	wideRecs := []string{
		`{"c11":11,"c00":0,"c05":5}`,
		`{"c00":20,"c11":22,"c05":25}`,
		`{"\u006300":30,"c05":35}`,
	}
	for round := 0; round < 2; round++ {
		c := mustOK(run(&wideDec, wideSchema, ProjectedPathSet{}, wideRecs))
		for row, want := range []int64{0, 20, 30} {
			if got, ok := c.Columns[0].Int64(row); !ok || got != want {
				t.Fatalf("宽表 row=%d c00=%d valid=%v，期望 %d", row, got, ok, want)
			}
		}
		c.Release()
	}
	mustBad(run(&wideDec, wideSchema, ProjectedPathSet{}, []string{`{"c05":1,"\u006305":2}`}))
}
