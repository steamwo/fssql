package json

import (
	"strings"
	"testing"
)

// TestTokenizerSpanBoundaries 校验 8 字节跳跃扫描在边界各偏移遇到引号、反斜杠、控制字节与多字节 UTF-8 时，连续 Next 结果与跨度正确。
func TestTokenizerSpanBoundaries(t *testing.T) {
	cases := []struct {
		special, extra, wantRaw string
		wantErr                 bool
	}{
		{"", "", "", false},
		{`\"`, "tail", `\"tail`, false},
		{`\\`, "tail", `\\tail`, false},
		{`\u0041`, "tail", `\u0041tail`, false},
		{"\x00", "", "", true},
		{"\x1f", "", "", true},
		{"é", "中z", "é中z", false},
		{"🙂", "x", "🙂x", false},
	}
	for off := 0; off < 17; off++ {
		prefix := strings.Repeat("a", off)
		for i, tc := range cases {
			input := []byte(`"` + prefix + tc.special + tc.extra + `""next"`)
			tz := NewTokenizer(input)
			tok, err := tz.Next()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("off=%d case=%d: expected control error, got %+v", off, i, tok)
				}
				continue
			}
			if err != nil || tok.Kind != TokenString || string(tok.Raw) != prefix+tc.wantRaw || tok.Start != 0 {
				t.Fatalf("off=%d case=%d: tok=%+v err=%v want=%q", off, i, tok, err, prefix+tc.wantRaw)
			}
			tok2, err := tz.Next()
			if err != nil || tok2.Kind != TokenString || string(tok2.Raw) != "next" || tok2.Start != tok.End {
				t.Fatalf("off=%d case=%d: tok2=%+v err=%v end=%d", off, i, tok2, err, tok.End)
			}
			if eof, err := tz.Next(); err != nil || eof.Kind != TokenEOF || eof.Start != len(input) {
				t.Fatalf("off=%d case=%d: eof=%+v err=%v", off, i, eof, err)
			}
		}
	}
}
