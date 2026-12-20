package streams_test

import (
	"context"
	"errors"
	"iter"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dkoshenkov/streams/v2"
)

func evenStrings(in streams.Pipeline[int]) streams.Pipeline[string] {
	return in.Filter(func(n int) bool { return n%2 == 0 }).Map(streams.Plain(strconv.Itoa))
}

func TestPipelineAddStage(t *testing.T) {
	var source counter
	var calls int
	takeTwo := func(in streams.Pipeline[string]) streams.Pipeline[string] {
		calls++
		return in.Take(2)
	}
	p := streams.From(source.All()).Pipeline().
		AddStage(streams.Plain(evenStrings)).
		AddStage(streams.Plain(takeTwo))
	seq := p.Seq(t.Context())
	if calls != 0 || source.visits != 0 {
		t.Fatal("stage or source called before iteration")
	}
	for pass := 1; pass <= 2; pass++ {
		got := seq.Collect()
		if !slices.Equal(got, []string{"0", "2"}) || calls != pass || source.visits != 3*pass {
			t.Fatalf("pass %d: got %v after %d calls and %d visits", pass, got, calls, source.visits)
		}
	}
}

func TestAddStagePerIteration(t *testing.T) {
	type key struct{}
	var calls int
	var stageCtx context.Context
	stage := func(ctx context.Context, in streams.Pipeline[int]) streams.Pipeline[string] {
		calls++
		stageCtx = ctx
		prefix := ctx.Value(key{}).(string)
		return in.Map(func(ctx context.Context, n int) string {
			if ctx.Err() != nil || ctx.Value(key{}) != prefix {
				t.Fatal("mapping context lost the iteration's value or was canceled early")
			}
			return prefix + strconv.Itoa(n)
		})
	}
	p := streams.From(slices.Values([]int{1, 2})).Pipeline().AddStage(stage)
	p.Take(0).Seq(t.Context()).Count()
	if calls != 0 {
		t.Fatal("stage built before its input was needed")
	}
	for i, prefix := range []string{"a", "b"} {
		parent := context.WithValue(t.Context(), key{}, prefix)
		got := p.Seq(parent).Collect()
		if !slices.Equal(got, []string{prefix + "1", prefix + "2"}) || calls != i+1 {
			t.Fatalf("got %v after %d stage calls", got, calls)
		}
		if stageCtx.Err() != context.Canceled || parent.Err() != nil {
			t.Fatalf("stage error %v, parent error %v", stageCtx.Err(), parent.Err())
		}
	}
}

func TestAddStageRejectsMultipleLocalContexts(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic for two local contexts")
		}
	}()
	p := streams.From(slices.Values([]int{1})).Pipeline()
	p.AddStage(func(_ context.Context, in streams.Pipeline[int]) streams.Pipeline[int] {
		return in
	}, t.Context(), t.Context())
}

func TestAddStageAsync(t *testing.T) {
	for _, mode := range []string{"local", "parent", "take"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				parent, cancel := context.WithCancel(t.Context())
				defer cancel()
				local, stop := context.WithTimeout(t.Context(), time.Hour)
				defer stop()
				deadline, _ := local.Deadline()
				waiting := make(chan struct{})
				var stageErr, mapErr error
				stage := func(ctx context.Context, in streams.Pipeline[int]) streams.Pipeline[string] {
					return in.Map(func(itemCtx context.Context, n int) string {
						if n == 1 {
							return "first"
						}
						for _, c := range []context.Context{ctx, itemCtx} {
							if d, ok := c.Deadline(); !ok || !d.Equal(deadline) {
								t.Errorf("deadline = %v, want %v", d, deadline)
							}
						}
						close(waiting)
						<-itemCtx.Done()
						stageErr, mapErr = ctx.Err(), itemCtx.Err()
						return "late"
					})
				}
				p := streams.From(slices.Values([]int{1, 2})).Pipeline().
					Buffer(1).AddStage(stage, local).Async()
				if mode == "take" {
					p = p.Take(1)
				}
				tail := streams.From(slices.Values([]string{"tail"})).Pipeline()
				var got []string
				for v := range p.Chain(tail).Seq(parent) {
					got = append(got, v)
					if v == "first" {
						<-waiting
						switch mode {
						case "local":
							stop()
						case "parent":
							cancel()
						}
					}
				}
				want := []string{"first", "tail"}
				if mode == "parent" {
					want = want[:1]
				}
				if !slices.Equal(got, want) || stageErr != context.Canceled || mapErr != context.Canceled {
					t.Fatalf("got %v, stage error %v, map error %v", got, stageErr, mapErr)
				}
			})
		})
	}
}

func TestWithContextAsync(t *testing.T) {
	for _, mode := range []string{"local", "parent", "take", "break"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				parent, cancel := context.WithCancel(t.Context())
				defer cancel()
				local, stop := context.WithCancel(t.Context())
				defer stop()
				waiting := make(chan struct{})
				var workerErr error
				stage := func(_ context.Context, in streams.Pipeline[int]) streams.Pipeline[string] {
					return in.ParallelMapContext(2, func(ctx context.Context, n int) string {
						if n == 1 {
							<-waiting
							return "first"
						}
						close(waiting)
						<-ctx.Done()
						workerErr = ctx.Err()
						return "late"
					})
				}
				p := streams.From(slices.Values([]int{1, 2})).Pipeline().
					Buffer(1).AddStage(streams.WithContext(local, stage)).Async()
				if mode == "take" {
					p = p.Take(1)
				}
				tail := streams.From(slices.Values([]string{"tail"})).Pipeline()
				var got []string
				for v := range p.Chain(tail).Seq(parent) {
					got = append(got, v)
					if mode == "break" {
						break
					}
					if mode == "local" {
						stop()
					}
					if mode == "parent" {
						cancel()
					}
				}
				want := []string{"first"}
				if mode == "local" || mode == "take" {
					want = append(want, "tail")
				}
				if !slices.Equal(got, want) || workerErr != context.Canceled {
					t.Fatalf("got %v and worker error %v, want %v and cancellation", got, workerErr, want)
				}
				if (parent.Err() != nil) != (mode == "parent") || (local.Err() != nil) != (mode == "local") {
					t.Fatalf("parent error %v, local error %v", parent.Err(), local.Err())
				}
			})
		})
	}
}

func TestWithContextDeadline(t *testing.T) {
	for _, earlier := range []string{"parent", "local"} {
		t.Run(earlier, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				short := time.Now().Add(time.Second)
				global, limit := short, short.Add(time.Hour)
				if earlier == "local" {
					global, limit = limit, global
				}
				parent, cancel := context.WithDeadline(t.Context(), global)
				defer cancel()
				local, stop := context.WithDeadline(t.Context(), limit)
				defer stop()
				var sourceErr error
				p := streams.FromContext(func(ctx context.Context) iter.Seq[int] {
					return func(func(int) bool) {
						if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(short) {
							t.Errorf("source deadline = %v, want %v", deadline, short)
						}
						<-ctx.Done()
						sourceErr = ctx.Err()
					}
				}).Async().AddStage(streams.WithContext(local, streams.Plain(evenStrings))).Buffer(2)
				if p.Seq(parent).Count() != 0 || sourceErr != context.DeadlineExceeded || !time.Now().Equal(short) {
					t.Fatalf("source error %v at %v, want deadline at %v", sourceErr, time.Now(), short)
				}
			})
		})
	}
}

func TestWithContextReuse(t *testing.T) {
	local, stop := context.WithCancel(t.Context())
	defer stop()
	var source counter
	p := streams.From(source.All()).Pipeline().AddStage(streams.WithContext(local, streams.Plain(evenStrings)))
	seq := p.Seq(t.Context())
	if got := seq.Take(1).Collect(); !slices.Equal(got, []string{"0"}) {
		t.Fatal(got)
	}
	for range seq {
		stop()
	}
	if got := seq.Collect(); len(got) != 0 || source.visits != 2 {
		t.Fatalf("got %v after %d visits, want no values and 2 visits", got, source.visits)
	}
}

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
		}).Async().Map(func(_ context.Context, n int) string {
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
			}).Async().Map(func(_ context.Context, n int) string {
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
				p = p.Take(1).Map(func(_ context.Context, s string) string { return s + "!" }).Async()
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
	p := streams.ZipPipeline(left, right).Async().Map(func(_ context.Context, pair streams.Entry[int, string]) string {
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

func TestPipelineSortedBy(t *testing.T) {
	for _, tc := range []struct {
		cancelAt int
		wantKeys int
		want     []int
	}{
		{0, 0, nil},
		{1, 1, nil},
		{-1, 3, []int{2, 3, 1}},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		p := streams.From(func(yield func(int) bool) {
			slices.Values([]int{3, 1, 2})(yield)
			if tc.cancelAt == 0 {
				cancel()
			}
		}).Pipeline().SortedBy(func(v int) int {
			calls++
			if calls == tc.cancelAt {
				cancel()
			}
			return v % 2
		})
		got := p.Seq(ctx).Collect()
		cancel()
		if calls != tc.wantKeys || !slices.Equal(got, tc.want) {
			t.Fatalf("cancelAt=%d: got %d key calls and %v, want %d and %v", tc.cancelAt, calls, got, tc.wantKeys, tc.want)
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
	p := streams.From(slices.Values([]int{1})).Pipeline().Map(func(context.Context, int) int {
		panic(failure)
	}).Async().Async()
	defer func() {
		if got := recover(); got != failure {
			t.Errorf("recovered %v, want %v", got, failure)
		}
	}()
	p.Seq(t.Context()).Collect()
}
