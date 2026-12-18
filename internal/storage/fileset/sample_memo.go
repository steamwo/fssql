package fileset

import "sync"

const maxStatementSamples = 16

// StatementSampleMemo shares immutable schema samples only between binding and
// execution of one statement. Callers must re-plan the file set before lookup,
// then use its current fingerprint and the original source/options literal.
type StatementSampleMemo[T any] struct {
	mu      sync.Mutex
	entries map[string]statementSample[T]
}

type statementSample[T any] struct {
	fingerprint string
	value       T
}

func (m *StatementSampleMemo[T]) Lookup(source, fingerprint string) (T, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.entries[source]
	if !ok || entry.fingerprint != fingerprint {
		var none T
		return none, false
	}
	return entry.value, true
}

func (m *StatementSampleMemo[T]) Remember(source, fingerprint string, value T) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.entries == nil {
		m.entries = make(map[string]statementSample[T])
	}
	if _, exists := m.entries[source]; exists || len(m.entries) < maxStatementSamples {
		m.entries[source] = statementSample[T]{fingerprint: fingerprint, value: value}
	}
}
