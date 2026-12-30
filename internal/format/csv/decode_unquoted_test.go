package csv

import (
	"fmt"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
)

// TestDecodeUnquotedLFCrossLineEndings 校验无引号 LF 快路径与 CRLF 通用路径输出一致，且投影、NULL 字面量与字段数校验一致。
func TestDecodeUnquotedLFCrossLineEndings(t *testing.T) {
	mgr, scope, bm := testMemory(4 << 20)
	schema := []types.LogicalType{{ID: types.BigInt}, {ID: types.Varchar}, {ID: types.BigInt}}
	snapshot := func(input string, projection []int) (string, error) {
		chunk, consumed, err := DecodeChunk([]byte(input), schema, DecodeOptions{Final: true, NullLiteral: []byte("NULL"), Projection: projection}, scope, bm)
		if err != nil {
			return "", err
		}
		defer chunk.Release()
		var parts []string
		for r := 0; r < chunk.Cardinality; r++ {
			for c := range schema {
				if !chunk.Columns[c].IsValid(r) {
					parts = append(parts, "N")
				} else if c != 1 {
					v, _ := chunk.Columns[c].Int64(r)
					parts = append(parts, fmt.Sprintf("I%d", v))
				} else {
					s, _ := chunk.Columns[c].String(r)
					parts = append(parts, "S"+s)
				}
			}
		}
		if consumed != len(input) {
			return "", fmt.Errorf("consumed=%d want=%d", consumed, len(input))
		}
		return strings.Join(parts, ","), nil
	}
	for _, projection := range [][]int{nil, {1, 2}, {0}} {
		got, err := snapshot("1,foo,NULL\n2,bar,30\n", projection)
		if err != nil {
			t.Fatalf("LF projection %v: %v", projection, err)
		}
		want, err := snapshot("1,foo,NULL\r\n2,bar,30\r\n", projection)
		if err != nil || got != want {
			t.Fatalf("projection %v: LF=%q CRLF=%q err=%v", projection, got, want, err)
		}
	}
	for _, bad := range []string{"1,x\n", "1,x,3,extra\n"} {
		if _, err := snapshot(bad, []int{0, 2}); err == nil {
			t.Fatalf("expected field-count error for %q", bad)
		}
	}
	if _, err := snapshot("1,x,bad\n", []int{0, 2}); err == nil {
		t.Fatal("selected bad bigint must fail")
	}
	if got, err := snapshot("1,bad,3\n", []int{0, 2}); err != nil || got != "I1,N,I3" {
		t.Fatalf("unselected column bad text: got=%q err=%v", got, err)
	}
	_ = scope.Close()
	if mgr.Used() != 0 {
		t.Fatalf("leaked managed memory: %d", mgr.Used())
	}
}

// TestDecodeUnquotedBatchBoundaries 覆盖超 32KiB 批次、跨块引号换行、maxRows 前后列数错误与非 final 断尾。
func TestDecodeUnquotedBatchBoundaries(t *testing.T) {
	mgr, scope, bm := testMemory(32 << 20)
	defer func() {
		scope.Close()
		if mgr.Used() != 0 {
			t.Errorf("托管内存泄漏: %d", mgr.Used())
		}
	}()
	schema2 := []types.LogicalType{{ID: types.BigInt}, {ID: types.Varchar}}
	dec := func(s string, final bool, maxRows int) (*vector.DataChunk, int, error) {
		return DecodeChunk([]byte(s), schema2, DecodeOptions{Final: final, MaxRows: maxRows}, scope, bm)
	}
	// 1000 行宽记录超过 32 KiB；按 MaxRows 切出的两批均不超过 vector.DefaultVectorSize。
	var sb strings.Builder
	for i := 0; i < 1000; i++ {
		fmt.Fprintf(&sb, "%d,%s\n", i, strings.Repeat("a", 70))
	}
	full := sb.String()
	first, consumed, err := dec(full, false, 600)
	if err != nil {
		t.Fatalf("首批解码失败: %v", err)
	}
	okFirst := consumed > 32*1024 && consumed < len(full) && first.Cardinality == 600
	first.Release()
	if !okFirst {
		t.Fatalf("首批跨 32KiB 截断异常: consumed=%d total=%d", consumed, len(full))
	}
	rest, restConsumed, err := dec(full[consumed:], true, 2048)
	if err != nil {
		t.Fatalf("剩余批次解码失败: %v", err)
	}
	okRest := restConsumed == len(full)-consumed && rest.Cardinality == 400
	rest.Release()
	if !okRest {
		t.Fatalf("剩余批次行数或消费长度异常: consumed=%d/%d", restConsumed, len(full)-consumed)
	}

	// 跨块引号换行：引号字段超过 32KiB 且内含换行。
	quoted := "1,\"" + strings.Repeat("x", 32*1024) + "\nmid\n" + strings.Repeat("y", 64) + "\"\n"
	qc, qcons, err := dec(quoted, true, 10)
	if err != nil {
		t.Fatalf("跨块引号换行解码失败: %v", err)
	}
	s0, _ := qc.Columns[1].String(0)
	okQ := qcons == len(quoted) && qc.Cardinality == 1 && strings.Contains(s0, "\nmid\n")
	qc.Release()
	if !okQ {
		t.Fatalf("跨块引号换行内容不符: consumed=%d", qcons)
	}

	// maxRows 之前列数错误立即报错；maxRows 之后的错误本批不报、续批报错。
	if c, _, err := dec("1,a,extra\n2,b\n", true, 5); err == nil {
		c.Release()
		t.Fatal("maxRows 之前列数过多未报错")
	}
	c, cons, err := dec("1,a\n2,b\n3,c,bad\n", true, 2)
	if err != nil {
		t.Fatalf("前批解码不应受后续坏行影响: %v", err)
	}
	okPart := c.Cardinality == 2 && cons == len("1,a\n2,b\n")
	c.Release()
	if !okPart {
		t.Fatalf("前批消费范围不符: %d", cons)
	}
	if c2, _, err := dec("3,c,bad\n", true, 2); err == nil {
		c2.Release()
		t.Fatal("续批的列数错误未报错")
	}

	// 非 final 无完整行返回 nil 且不消费；补全后可正常解析。
	nf, ncons, err := dec("7,hel", false, 10)
	if err != nil || nf != nil || ncons != 0 {
		if nf != nil {
			nf.Release()
		}
		t.Fatalf("非 final 无完整行应返回 nil: chunk=%v consumed=%d err=%v", nf, ncons, err)
	}
	nf2, ncons2, err := dec("7,hello\n", true, 10)
	if err != nil {
		t.Fatalf("补全断尾解码失败: %v", err)
	}
	okTail := nf2.Cardinality == 1 && ncons2 == len("7,hello\n")
	nf2.Release()
	if !okTail {
		t.Fatal("补全断尾结果不符")
	}
}
