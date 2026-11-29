package csv

import "bytes"

// A quote-free window needs only record boundaries for sizing. decodeRows
// still validates every field and the schema. Quoted windows retain the shared
// lexical state machine, including embedded newlines and escaped quotes.
func countUnquotedRows(input []byte, final bool, maxRows int) (rows, consumed int, err error) {
	pos := 0
	for pos < len(input) {
		index := bytes.IndexAny(input[pos:], "\r\n")
		if index < 0 {
			break
		}
		end := pos + index + 1
		if input[end-1] == '\r' && end < len(input) && input[end] == '\n' {
			end++
		}
		rows++
		consumed, pos = end, end
		if rows == maxRows {
			return rows, consumed, nil
		}
	}
	if final && pos < len(input) {
		rows++
		consumed = len(input)
	}
	return rows, consumed, nil
}
