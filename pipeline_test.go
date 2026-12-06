package streams_test

import (
	"context"
	"errors"
	"iter"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/dkoshenkov/streams"
)

func TestAsyncPipelineOverlapsStages(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mapStarted := make(chan struct{})
	filterReachedSecond := make(chan struct{})
	p := streams.From(slices.Values([]int{1, 2})).Pipeline().
		Filter(func(n int) bool {
			if n == 2 {
				select {
				case <-mapStarted:
					close(filterReachedSecond)
				case <-ctx.Done():
					return false
				}
			}
			return true
		}).Async().Map(func(n int) string {
		if n == 1 {
			close(mapStarted)
			select {
			case <-filterReachedSecond:
			case <-ctx.Done():
			}
		}
		return strconv.Itoa(n)
	})
	seq := p.Seq(ctx)
	select {
	case <-mapStarted:
		t.Fatal("pipeline started before iteration")
	default:
	}
	if got := seq.Collect(); !slices.Equal(got, []string{"1", "2"}) || ctx.Err() != nil {
		t.Fatalf("got %v, context error %v", got, ctx.Err())
	}
}

func TestAsyncPipelineStopsUpstream(t *testing.T) {
	for _, method := range []string{"break", "take", "internal take", "nested iterator"} {
		t.Run(method, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			sourceStopped := make(chan struct{})
			filterSearching := make(chan struct{})
			var source iter.Seq[int] = func(yield func(int) bool) {
				defer close(sourceStopped)
				for n := 0; ctx.Err() == nil && yield(n); n++ {
				}
			}
			input := streams.From(source).Pipeline()
			if method == "nested iterator" {
				input = streams.From(slices.Values([]int{0})).Pipeline().
					FlatMap(func(int) iter.Seq[int] { return source })
			}
			p := input.Filter(func(n int) bool {
				if n == 1 {
					close(filterSearching)
				}
				return n == 0
			}).Async().Map(func(n int) string {
				select {
				case <-filterSearching:
				case <-ctx.Done():
				}
				return strconv.Itoa(n)
			}).Async()

			var got []string
			switch method {
			case "break":
				for v := range p.Seq(ctx) {
					got = append(got, v)
					break
				}
			case "take", "nested iterator":
				got = p.Seq(ctx).Take(1).Collect()
			case "internal take":
				p = p.Take(1).Map(func(s string) string { return s + "!" }).Async()
				got = p.Seq(ctx).Collect()
			}
			want := "0"
			if method == "internal take" {
				want = "0!"
			}
			if !slices.Equal(got, []string{want}) || ctx.Err() != nil {
				t.Fatalf("got %v, want [%s], context error %v", got, want, ctx.Err())
			}
			select {
			case <-sourceStopped:
			default:
				t.Fatal("iteration returned before the source stopped")
			}
		})
	}
}

func TestAsyncPipelineCombinesInputs(t *testing.T) {
	left := streams.From(slices.Values([]int{3, 1, 3})).Pipeline().
		Async().DistinctBy(func(n int) int { return n }).
		Chain(streams.From(slices.Values([]int{2})).Pipeline()).
		SortedBy(func(n int) int { return n })
	right := streams.From(slices.Values([]string{"one", "two", "three"})).Pipeline().Async()
	p := streams.ZipPipeline(left, right).Async().Map(func(pair streams.Entry[int, string]) string {
		return strconv.Itoa(pair.Key) + " " + pair.Value
	})
	want := []string{"1 one", "2 two", "3 three"}
	seq := p.Seq(t.Context())
	for pass := range 2 {
		if got := seq.Collect(); !slices.Equal(got, want) {
			t.Fatalf("pass %d: got %v, want %v", pass+1, got, want)
		}
	}
}

func TestAsyncPipelineCancelsBlockingSource(t *testing.T) {
	limit, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(limit)
	defer cancel()
	stopped := make(chan struct{})
	p := streams.FromContext(func(sourceCtx context.Context) iter.Seq[int] {
		return func(func(int) bool) {
			defer close(stopped)
			cancel()
			select {
			case <-sourceCtx.Done():
			case <-limit.Done():
			}
		}
	}).Async().Async()
	if got := p.Seq(ctx).Collect(); len(got) != 0 || limit.Err() != nil {
		t.Fatalf("got %v, deadline context error %v", got, limit.Err())
	}
	select {
	case <-stopped:
	default:
		t.Fatal("iteration returned before the source stopped")
	}
}

func TestAsyncPipelinePropagatesPanic(t *testing.T) {
	failure := errors.New("producer panic")
	p := streams.From(slices.Values([]int{1})).Pipeline().Map(func(int) int {
		panic(failure)
	}).Async().Async()
	defer func() {
		if got := recover(); got != failure {
			t.Errorf("recovered %v, want %v", got, failure)
		}
	}()
	p.Seq(t.Context()).Collect()
}
