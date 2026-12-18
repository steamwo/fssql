package json

import (
	"errors"
	"testing"
)

func TestNDJSONQueuedRemaindersRunBeforeUnclaimedFiles(t *testing.T) {
	s := &NDJSONSource{jobs: []ndjsonJob{{offset: 100, length: 10}}}
	s.pushFront(ndjsonJob{offset: 10, length: 1})
	s.pushFront(ndjsonJob{offset: 20, length: 1})
	for _, want := range []int64{20, 10, 100} {
		got, ok, err := s.take()
		if err != nil || !ok || got.offset != want {
			t.Fatalf("job %v %v %v, want %d", got, ok, err, want)
		}
	}
	terminal := errors.New("read failed")
	s.fail(terminal)
	s.pushFront(ndjsonJob{offset: 20, length: 1})
	if len(s.remainders) != 0 {
		t.Fatal("requeued work after terminal failure")
	}
	if _, _, err := s.take(); !errors.Is(err, terminal) {
		t.Fatalf("terminal error=%v", err)
	}
}
