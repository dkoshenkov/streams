package streams_test

import (
	"context"
	"iter"
	"math"
	"slices"
	"strconv"
	"testing"

	"github.com/dkoshenkov/streams/v2"
)

func checkHints[T any](t *testing.T, s streams.Stream[T], want ...streams.SizeHint) {
	t.Helper()
	var got []streams.SizeHint
	for _, h := range s {
		got = append(got, h)
	}
	if !slices.Equal(got, want) {
		t.Errorf("remaining hints = %v, want %v", got, want)
	}
}

func TestSizeHints(t *testing.T) {
	xs := []int{1, 2, 2, 3}
	src := streams.FromSlice(xs)
	unknown := streams.SizeHint{Upper: -1}
	zero := streams.SizeHint{}
	one := streams.SizeHint{Lower: 1, Upper: 1}
	two := streams.SizeHint{Lower: 2, Upper: 2}
	three := streams.SizeHint{Lower: 3, Upper: 3}

	checkHints(t, src.Map(strconv.Itoa), three, two, one, zero)
	checkHints(t, src.Skip(1).Take(2), one, zero)
	checkHints(t, src.SkipWhile(func(v int) bool { return v < 2 }), two, one, zero)
	checkHints(t, src.Filter(func(v int) bool { return v == 2 }), streams.SizeHint{Upper: 2}, streams.SizeHint{Upper: 1})
	checkHints(t, src.FilterMap(func(v int) (string, bool) { return strconv.Itoa(v), v == 2 }).Take(2), streams.SizeHint{Upper: 1}, zero)
	checkHints(t, src.TakeWhile(func(v int) bool { return v < 2 }), streams.SizeHint{Upper: 3})
	checkHints(t, src.DistinctBy(func(v int) int { return v }), streams.SizeHint{Upper: 3}, streams.SizeHint{Upper: 2}, zero)
	checkHints(t, streams.From(slices.Values(xs)).Take(2), streams.SizeHint{Upper: 1}, zero)
	checkHints(t, streams.From2(slices.All(xs)), unknown, unknown, unknown, unknown)
	checkHints(t, src.Take(1).FlatMap(func(v int) iter.Seq[int] { return slices.Values([]int{v, v}) }), unknown, unknown)
	checkHints(t, streams.From(slices.Values(xs)).SortedBy(func(v int) int { return v }), three, two, one, zero)
}

func TestCombinedSizeHints(t *testing.T) {
	left := streams.FromSlice([]int{1, 2})
	right := streams.FromSlice([]string{"a", "b", "c"})
	checkHints(t, streams.Zip(left, right), streams.SizeHint{Lower: 1, Upper: 1}, streams.SizeHint{})
	unknown := streams.From(left.Seq())
	checkHints(t, streams.Zip(unknown, left), streams.SizeHint{Upper: 1}, streams.SizeHint{})
	checkHints(t, streams.Zip(left, unknown), streams.SizeHint{Upper: 1}, streams.SizeHint{})
	checkHints(t, streams.Zip(unknown, unknown), streams.SizeHint{Upper: -1}, streams.SizeHint{Upper: -1})
	checkHints(t, left.Chain(left), streams.SizeHint{Lower: 1, Upper: -1}, streams.SizeHint{Upper: -1}, streams.SizeHint{Lower: 1, Upper: 1}, streams.SizeHint{})
}

func TestCollectBounds(t *testing.T) {
	xs := make([]int, 100)
	for i := range xs {
		xs[i] = i
	}
	src := streams.FromSlice(xs)
	sparse := src.Filter(func(v int) bool { return v == 2 })
	if got := sparse.Collect(); !slices.Equal(got, []int{2}) || cap(got) >= len(xs)-2 {
		t.Fatalf("sparse Collect = %v, cap %d", got, cap(got))
	}
	got := sparse.CollectUpper()
	if !slices.Equal(got, []int{2}) || cap(got) != 98 {
		t.Fatalf("sparse CollectUpper = %v, cap %d", got, cap(got))
	}
	got[0] = -1
	if xs[2] != 2 {
		t.Fatal("CollectUpper modified the input")
	}
	if got := src.Filter(func(int) bool { return false }).CollectUpper(); got != nil {
		t.Fatalf("empty stream = %#v", got)
	}
	if got := src.Map(strconv.Itoa).Take(10).Collect(); len(got) != 10 || cap(got) != 10 || got[9] != "9" {
		t.Fatalf("Map.Take.Collect = %v, cap %d", got, cap(got))
	}
	if got := src.Take(10).Chain(streams.FromSlice([]int{})).CollectUpper(); !slices.Equal(got, xs[:10]) || cap(got) != 10 {
		t.Fatalf("unknown upper bound = %v, cap %d", got, cap(got))
	}
}

func TestCollectUpperOverflow(t *testing.T) {
	var s streams.Stream[int] = func(yield func(int, streams.SizeHint) bool) {
		yield(7, streams.SizeHint{Upper: math.MaxInt})
	}
	if got := s.CollectUpper(); !slices.Equal(got, []int{7}) {
		t.Fatal(got)
	}
}

func TestSeqAndCollectUpperAreLazy(t *testing.T) {
	var c counter
	s := streams.From(c.All()).Take(4)
	var seq iter.Seq[int] = s.Seq()
	if c.visits != 0 {
		t.Fatal("eager Seq")
	}
	for v := range seq {
		if v != 0 {
			t.Fatal(v)
		}
		break
	}
	if c.visits != 1 {
		t.Fatalf("Seq visited %d elements before break", c.visits)
	}
	if got := s.CollectUpper(); !slices.Equal(got, []int{0, 1, 2, 3}) || c.visits != 5 {
		t.Fatalf("got %v after %d visits", got, c.visits)
	}
}

func TestPipelineSizeHints(t *testing.T) {
	ctx := context.Background()
	src := streams.FromSlice([]int{1, 2, 3, 4, 5}).Pipeline()
	identity := func(n int) int { return n }
	one := streams.SizeHint{Lower: 1, Upper: 1}
	two := streams.SizeHint{Lower: 2, Upper: 2}
	zero := streams.SizeHint{}
	checkHints(t, src.Map(streams.Plain(identity)).Buffer(2).Batch(2).Seq(ctx), two, one, zero)
	checkHints(t, src.ParallelMap(2, identity).Skip(2).Seq(ctx), two, one, zero)
	checkHints(t, src.Take(1).ParallelMapUnordered(2, identity).Seq(ctx), streams.SizeHint{Upper: -1})
	checkHints(t, src.Filter(func(n int) bool { return n < 4 }).SortedBy(identity).Seq(ctx), two, one, zero)
	checkHints(t, streams.From(slices.Values([]int{1, 2, 3})).Pipeline().Batch(2).Seq(ctx), streams.SizeHint{Upper: -1}, zero)
}
