package parquet

import (
	"context"
	"errors"
	"testing"
)

func TestPackedIndicesMixedReadsMatchNext(t *testing.T) {
	const groups = 43
	for width := 0; width <= 32; width++ {
		// An unaligned packed run between RLE runs; include padding and
		// read across run boundaries and machine-word-sized tails.
		raw := []byte{byte(width), 6}
		raw = append(raw, make([]byte, (width+7)/8)...)
		raw = append(raw, groups*2+1)
		for i := 0; i < groups*width; i++ {
			raw = append(raw, byte(i*137+i/7+43))
		}
		raw = append(raw, 8)
		raw = append(raw, make([]byte, (width+7)/8)...)
		bulk, scalar := newDictionaryIndexStream(raw), newDictionaryIndexStream(raw)
		left := groups*8 + 7
		for i := 0; left > 0; i++ {
			n := min(left, []int{1, 7, 63, 32, 9, 111, 2}[i%7])
			got := make([]uint32, n)
			for j := range got {
				got[j] = 0xffffffff
			}
			if err := bulk.Read(got); err != nil {
				t.Fatalf("width %d: %v", width, err)
			}
			for j, x := range got {
				want, err := scalar.Next()
				if err != nil || x != want {
					t.Fatalf("width=%d chunk=%d row=%d: got %d want %d err=%v", width, i, j, x, want, err)
				}
			}
			left -= n
		}
		if err := bulk.Read(make([]uint32, 1)); err == nil {
			t.Fatalf("width %d: accepted overread", width)
		}
	}
	for _, raw := range [][]byte{{8, 3, 2}, {32, 1}, {1, 0}, {33, 2, 0}} {
		if err := newDictionaryIndexStream(raw).Read(make([]uint32, 1)); err == nil {
			t.Fatalf("accepted malformed %v", raw)
		}
	}
}

func TestPlainStringRejectPreservesCursor(t *testing.T) {
	dict := []string{"a", "", "\x00a", "long payload to force heap"}
	c, _ := dictionaryBatchCursor(t, dict, []dictionaryBatchTestPage{
		{plain: true, indices: []int{-1, -1, 0, 0, -1, 2, 3, 1}},
		{indices: []int{2, 1, -1}},
	}, false, nil)
	ctx := context.Background()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.rejectPlainStringBatch(canceled, 2, ""); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	check := func(n int, literal string, drop bool, consumed int64) {
		t.Helper()
		got, err := c.rejectPlainStringBatch(ctx, n, literal)
		if err != nil || got != drop || c.Consumed() != consumed {
			t.Fatalf("reject=%v consumed=%d err=%v", got, c.Consumed(), err)
		}
	}
	check(2, "", true, 2) // NULL is not empty text.
	check(3, "a\x00", true, 5)
	check(4, "missing", false, 5) // crossing the page must not consume levels
	check(3, "", false, 5)
	check(3, "\x00a", false, 5)
	out, err := c.ReadScalar(ctx, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	assertDictionaryBatchValues(t, out, dict, []int{2, 3, 1})
	check(3, "missing", false, 8) // dictionary fallback
	last, err := c.ReadScalar(ctx, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer last.Release()
	assertDictionaryBatchValues(t, last, dict, []int{2, 1, -1})
	if c.Consumed() != 11 || c.Metrics().DataValues != 7 {
		t.Fatalf("consumed=%d values=%d", c.Consumed(), c.Metrics().DataValues)
	}
}

func TestPlainStringRejectChecksLengthsBeforeCommit(t *testing.T) {
	c, _ := dictionaryBatchCursor(t, []string{"abc"}, []dictionaryBatchTestPage{{plain: true, indices: []int{0, 0}}}, false, nil)
	ctx := context.Background()
	if err := c.loadPage(ctx); err != nil {
		t.Fatal(err)
	}
	original := c.page.values.data
	for _, n := range []int{2, 6, 9, 13} {
		c.page.values.data = original[:n]
		if _, err := c.rejectPlainStringBatch(ctx, 2, "miss"); err == nil || c.Consumed() != 0 || c.page.values.off != 0 {
			t.Fatalf("n=%d consumed=%d err=%v", n, c.Consumed(), err)
		}
	}
	c.page.values.data = original
	if dropped, err := c.rejectPlainStringBatch(ctx, 2, "miss"); err != nil || !dropped {
		t.Fatalf("dropped=%v err=%v", dropped, err)
	}
}
