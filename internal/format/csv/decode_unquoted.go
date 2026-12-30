package csv

import (
	"bytes"
	"fmt"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/core/vector"
)

// decodeUnquotedLF 只接收已完成定界的无引号记录。未投影列仍参与列数检查和严格模式校验。
func decodeUnquotedLF(input []byte, schema []types.LogicalType, opts DecodeOptions, chunk *vector.DataChunk) error {
	selected := make([]bool, len(schema))
	for col := range schema {
		selected[col] = !opts.validateOnly && decodeColumnSelected(opts.Projection, col)
	}
	null := csvFieldNullLiteral(opts.NullLiteral, false)
	for row := 0; row < chunk.Cardinality; row++ {
		if len(input) == 0 {
			return fmt.Errorf("csv: decoded %d rows, planned %d", row, chunk.Cardinality)
		}
		line := input
		if end := bytes.IndexByte(input, '\n'); end >= 0 {
			line, input = input[:end], input[end+1:]
		} else {
			input = nil
		}
		for col, typ := range schema {
			end := bytes.IndexByte(line, opts.Lex.Delimiter)
			field := line
			if end >= 0 {
				field, line = line[:end], line[end+1:]
			}
			if selected[col] || opts.validateAll {
				var dst *vector.Vector
				if selected[col] {
					dst = chunk.Columns[col]
				}
				if err := decodeFormattedField(dst, typ, row, col, field, null, opts); err != nil {
					return fmt.Errorf("csv: row %d column %d: %w", row+1, col+1, err)
				}
			}
			if end < 0 && col+1 < len(schema) {
				return fmt.Errorf("csv: row %d has %d columns, want %d", row+1, col+1, len(schema))
			}
			if end >= 0 && col+1 == len(schema) {
				return fmt.Errorf("csv: row %d has more than %d columns", row+1, len(schema))
			}
		}
	}
	if len(input) != 0 {
		return fmt.Errorf("csv: decoded more rows than planned")
	}
	return nil
}
