package csv

import "bytes"

// plainLFBatch 按块统计换行，只在最后一块定位批次边界，避免每批重复扫描整个剩余窗口。
func plainLFBatch(input []byte, quote byte, final bool, maxRows int) (rows, consumed int, ok bool) {
	const blockSize = 32 << 10
	for start := 0; start < len(input); start += blockSize {
		block := input[start:min(start+blockSize, len(input))]
		if bytes.IndexByte(block, quote) >= 0 || bytes.IndexByte(block, '\r') >= 0 {
			return 0, 0, false
		}
		n := bytes.Count(block, []byte{'\n'})
		if rows+n >= maxRows {
			consumed = start
			for rows < maxRows {
				consumed += bytes.IndexByte(input[consumed:], '\n') + 1
				rows++
			}
			return rows, consumed, true
		}
		rows += n
	}
	if final && len(input) > 0 && input[len(input)-1] != '\n' {
		return rows + 1, len(input), true
	}
	return rows, bytes.LastIndexByte(input, '\n') + 1, true
}

// countUnquotedRows 混合换行逐个识别 CR、LF 和 CRLF。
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
