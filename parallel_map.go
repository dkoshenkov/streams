package streams

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
)

// ParallelMap applies f using up to n concurrent workers and yields results in
// input order. The shared queue admits up to 2*n values awaiting delivery.
// f must be safe to call concurrently, and input values must remain valid while
// the upstream produces more values. On early stop, the iteration waits for
// active calls to f to return. For n == 1 it behaves like Map(Plain(f)).
// It panics if n is less than one.
func (p Pipeline[T]) ParallelMap[R any](n int, f func(T) R) Pipeline[R] {
	return parallelMapStage(p, n, true, func(context.Context) func(T) R { return f })
}

// ParallelMapUnordered applies f like ParallelMap and yields results as workers
// publish them. With n == 1 it behaves like Map(Plain(f)). On early stop, it
// waits for active calls to f to return.
func (p Pipeline[T]) ParallelMapUnordered[R any](n int, f func(T) R) Pipeline[R] {
	return parallelMapStage(p, n, false, func(context.Context) func(T) R { return f })
}

// ParallelMapContext is like ParallelMap with a context scoped to the mapping
// stage. On early stop, it cancels that context before waiting for active calls
// to f. It inherits cancellation from Seq and panics if n is less than one.
func (p Pipeline[T]) ParallelMapContext[R any](n int, f func(context.Context, T) R) Pipeline[R] {
	return parallelMapContextStage(p, n, true, f)
}

// ParallelMapUnorderedContext is like ParallelMapContext and yields results
// as workers publish them. On early stop, it cancels the stage context before
// waiting for active calls to f.
func (p Pipeline[T]) ParallelMapUnorderedContext[R any](n int, f func(context.Context, T) R) Pipeline[R] {
	return parallelMapContextStage(p, n, false, f)
}

func parallelMapContextStage[T, R any](p Pipeline[T], n int, ordered bool, f func(context.Context, T) R) Pipeline[R] {
	return parallelMapStage(p, n, ordered, func(ctx context.Context) func(T) R {
		return func(v T) R { return f(ctx, v) }
	})
}

func parallelMapStage[T, R any](p Pipeline[T], n int, ordered bool, bind func(context.Context) func(T) R) Pipeline[R] {
	if n < 1 {
		panic("streams: ParallelMap requires at least one worker")
	}
	if n == 1 {
		stage := Pipeline[R]{build: func(ctx context.Context) Stream[R] {
			return p.build(ctx).Map(bind(ctx))
		}}
		return Pipeline[R]{build: stage.Seq}
	}
	return Pipeline[R]{build: func(parent context.Context) Stream[R] {
		return func(yield func(R, SizeHint) bool) {
			parallelMap(parent, p, n, ordered, bind, yield)
		}
	}}
}

type indexedValue[T any] struct {
	slot  int
	value T
	hint  SizeHint
}

func parallelMap[T, R any](parent context.Context, p Pipeline[T], n int, ordered bool, bind func(context.Context) func(T) R, yield func(R, SizeHint) bool) {
	ctx, cancel := context.WithCancel(parent)
	if ctx.Err() != nil {
		cancel()
		return
	}

	var group sync.WaitGroup
	var recordFailure sync.Once
	var failure any
	var aborted bool
	start := func(run func()) {
		group.Go(func() {
			returned := false
			defer func() {
				if !returned {
					cause := recover()
					recordFailure.Do(func() {
						failure, aborted = cause, true
						cancel()
					})
				}
			}()
			run()
			returned = true
		})
	}
	consumerReturned := false
	defer func() {
		cancel()
		group.Wait()
		if consumerReturned && aborted {
			if failure != nil {
				panic(failure)
			}
			runtime.Goexit()
		}
	}()

	// An admitted value holds its slot until the consumer processes it.
	// Either channel can hold the entire window, so an admitted send fits.
	window := 2 * n
	inFlight := make(chan struct{}, window)
	jobs := make(chan indexedValue[T], window)
	results := make(chan indexedValue[R], window)
	f := bind(ctx)
	var workersLeft atomic.Int64
	workersLeft.Store(int64(n))
	for range n {
		start(func() {
			defer func() {
				if workersLeft.Add(-1) == 0 {
					close(results)
				}
			}()
			mapWorker(ctx, jobs, results, f)
		})
	}
	start(func() {
		defer close(jobs)
		slot := 0
		for v, hint := range p.build(ctx) {
			select {
			case <-ctx.Done():
				return
			case inFlight <- struct{}{}:
			}
			jobs <- indexedValue[T]{slot: slot, value: v, hint: hint}
			slot = (slot + 1) % window
		}
	})

	if ordered {
		readMappedInOrder(ctx, results, inFlight, yield)
	} else {
		readMappedAsReady(ctx, results, inFlight, yield)
	}
	consumerReturned = true
}

func mapWorker[T, R any](ctx context.Context, jobs <-chan indexedValue[T], results chan<- indexedValue[R], f func(T) R) {
	for {
		select {
		case <-ctx.Done():
			return
		case job, ok := <-jobs:
			if !ok || ctx.Err() != nil {
				return
			}
			results <- indexedValue[R]{slot: job.slot, value: f(job.value), hint: job.hint}
		}
	}
}

func readMappedInOrder[R any](ctx context.Context, results <-chan indexedValue[R], inFlight <-chan struct{}, yield func(R, SizeHint) bool) {
	type resultSlot struct {
		value R
		hint  SizeHint
		ready bool
	}
	pending := make([]resultSlot, cap(inFlight))
	next := 0
	for {
		select {
		case <-ctx.Done():
			return
		case result, ok := <-results:
			if !ok {
				return
			}
			pending[result.slot] = resultSlot{value: result.value, hint: result.hint, ready: true}
			for pending[next].ready {
				if ctx.Err() != nil || !yield(pending[next].value, pending[next].hint) {
					return
				}
				pending[next] = resultSlot{}
				next = (next + 1) % len(pending)
				<-inFlight
			}
		}
	}
}

func readMappedAsReady[R any](ctx context.Context, results <-chan indexedValue[R], inFlight <-chan struct{}, yield func(R, SizeHint) bool) {
	for {
		select {
		case <-ctx.Done():
			return
		case result, ok := <-results:
			// Completion order invalidates the input position of each hint.
			if !ok || ctx.Err() != nil || !yield(result.value, SizeHint{Upper: -1}) {
				return
			}
			<-inFlight
		}
	}
}
