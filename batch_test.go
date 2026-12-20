package streams_test

import (
	"slices"
	"testing"

	"github.com/dkoshenkov/streams/v2"
)

func TestBatchPipeline(t *testing.T) {
	source := streams.From(slices.Values([]int{1, 2, 3, 4, 5})).Pipeline()
	want := [][]int{{1, 2}, {3, 4}, {5}}
	got := source.Batch(2).Async().Seq(t.Context()).Collect()
	if !slices.EqualFunc(got, want, slices.Equal[[]int]) {
		t.Fatalf("got %v, want %v", got, want)
	}
	var visits int
	counted := streams.From(func(yield func(int) bool) {
		for i := range 10 {
			visits++
			if !yield(i) {
				return
			}
		}
	}).Pipeline()
	first := counted.Batch(2).Take(1).Seq(t.Context()).Collect()
	if visits != 2 || !slices.EqualFunc(first, [][]int{{0, 1}}, slices.Equal[[]int]) {
		t.Fatalf("got %v after %d visits", first, visits)
	}
}
