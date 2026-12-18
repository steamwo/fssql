package csv

import (
	"fmt"
	"testing"
)

func TestCSVQueuedRemaindersRunBeforeUnclaimedFiles(t *testing.T) {
	s := &Source{jobs: []rangeJob{{offset: 100, length: 10}, {offset: 200, length: 10}}}
	s.pushFront(rangeJob{offset: 10, length: 1})
	s.pushFront(rangeJob{offset: 20, length: 1})
	for _, want := range []int64{20, 10, 100, 200} {
		got, ok, err := s.takeJob()
		if err != nil || !ok || got.offset != want {
			t.Fatalf("job %v %v %v, want %d", got, ok, err, want)
		}
	}
}

func BenchmarkCSVQueuedRemainder(b *testing.B) {
	for _, files := range []int{100, 1_000, 10_000} {
		b.Run(fmt.Sprintf("files_%d", files), func(b *testing.B) {
			s := &Source{jobs: make([]rangeJob, files)}
			job := rangeJob{length: 10}
			s.pushFront(job)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, ok, _ := s.takeJob(); !ok {
					b.Fatal("no task available")
				}
				s.pushFront(job)
			}
		})
	}
}
