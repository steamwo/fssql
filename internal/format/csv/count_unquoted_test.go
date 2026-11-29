package csv

import (
	"math/rand"
	"testing"
)

// Independently step the original byte machine: sizing must preserve exact
// CR/LF consumption at every maxRows and final/non-final boundary.
func TestUnquotedSizingMatchesByteMachine(t *testing.T) {
	rng := rand.New(rand.NewSource(81))
	for _, cfg := range []LexConfig{DefaultLexConfig(), {Delimiter: '|', Quote: '\''}, {Delimiter: 0x81, Quote: 0x82}} {
		for iteration := 0; iteration < 500; iteration++ {
			input := make([]byte, rng.Intn(128))
			alphabet := []byte{'a', '0', ' ', 0, 0xff, cfg.Delimiter, '\r', '\n'}
			for i := range input {
				input[i] = alphabet[rng.Intn(len(alphabet))]
			}
			for _, final := range []bool{false, true} {
				for _, maximum := range []int{1, 2, 7, 2048} {
					machine, _ := NewMachine(cfg)
					rows, consumed, last := 0, 0, 0
					for i, b := range input {
						event, err := machine.Step(b)
						if err != nil {
							t.Fatal(err)
						}
						if event.Has(EventRecordEnd) {
							rows++
							consumed = i + 1
							if b == '\r' && i+1 < len(input) && input[i+1] == '\n' {
								consumed++
							}
							last = consumed
							if rows == maximum {
								break
							}
						}
					}
					if rows < maximum && final && last < len(input) {
						rows++
						consumed = len(input)
					}
					gotRows, gotConsumed, err := countChunkRows(input, cfg, final, maximum)
					if err != nil || gotRows != rows || gotConsumed != consumed {
						t.Fatalf("%q final=%v max=%d: %d/%d/%v want %d/%d", input, final, maximum, gotRows, gotConsumed, err, rows, consumed)
					}
				}
			}
		}
	}
}
