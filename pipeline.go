package streams

import (
	"cmp"
	"context"
	"iter"
	"runtime"
	"slices"
)

// Pipeline is a lazy stream with optional asynchronous boundaries.
type Pipeline[T any] struct {
	build func(context.Context) Stream[T]
}

// Stage builds an output pipeline for one iteration without consuming its input.
type Stage[In, Out any] func(context.Context, Pipeline[In]) Pipeline[Out]

// Plain adapts a function without a context for Pipeline.Map or Pipeline.AddStage.
// Cancellation cannot interrupt a call to f that is already in progress.
func Plain[In, Out any](f func(In) Out) func(context.Context, In) Out {
	return func(_ context.Context, v In) Out { return f(v) }
}

// AddStage calls stage once when each iteration reaches it. The optional
// local context limits the stage and its input as in WithContext.
// The stage context is canceled when the stage finishes or stops early.
// It panics if more than one local context is supplied.
func (p Pipeline[T]) AddStage[R any](stage Stage[T, R], local ...context.Context) Pipeline[R] {
	out := Pipeline[R]{build: func(ctx context.Context) Stream[R] {
		return stage(ctx, p).build(ctx)
	}}
	switch len(local) {
	case 0:
		return Pipeline[R]{build: out.Seq}
	case 1:
		return out.withContext(local[0])
	default:
		panic("streams: AddStage accepts at most one local context")
	}
}

// WithContext lets local stop stage and its input without canceling downstream
// stages. Each iteration inherits the values and cancellation of its pipeline
// context and uses the earlier of the two deadlines.
func WithContext[In, Out any](local context.Context, stage Stage[In, Out]) Stage[In, Out] {
	// AddStage gets the iteration context when the returned pipeline runs.
	return Plain(func(in Pipeline[In]) Pipeline[Out] {
		return in.AddStage(stage, local)
	})
}

func (p Pipeline[T]) withContext(local context.Context) Pipeline[T] {
	return Pipeline[T]{build: func(parent context.Context) Stream[T] {
		return func(yield func(T, SizeHint) bool) {
			if local.Err() != nil || parent.Err() != nil {
				return
			}
			ctx, cancel := context.WithCancelCause(parent)
			defer cancel(nil)
			if deadline, ok := local.Deadline(); ok {
				var release context.CancelFunc
				ctx, release = context.WithDeadline(ctx, deadline)
				defer release()
			}
			stop := context.AfterFunc(local, func() {
				// Let the deadline timer report DeadlineExceeded.
				if local.Err() != context.DeadlineExceeded {
					cancel(context.Cause(local))
				}
			})
			defer stop()
			p.Seq(ctx)(func(v T, hint SizeHint) bool {
				// AfterFunc is asynchronous, even when yield itself cancels local.
				return local.Err() == nil && yield(v, SizeHint{Upper: hint.Upper}) && local.Err() == nil
			})
		}
	}}
}

// Pipeline starts a pipeline from s. Use FromContext for sources that need
// cancellation while waiting to yield a value.
func (s Stream[T]) Pipeline() Pipeline[T] {
	source := Pipeline[T]{build: func(context.Context) Stream[T] { return s }}
	return Pipeline[T]{build: source.Seq}
}

// FromContext opens a source on each iteration. The source's context is
// canceled when its input is no longer needed, including after an early stop.
func FromContext[T any](open func(context.Context) iter.Seq[T]) Pipeline[T] {
	source := Pipeline[T]{build: func(ctx context.Context) Stream[T] {
		return From(open(ctx))
	}}
	// Give the source its own scope so an intermediate Take can stop it
	// without canceling the downstream stages.
	return Pipeline[T]{build: source.Seq}
}

// Seq returns a stream for the pipeline. Each iteration has its own cancellation
// scope and waits for its asynchronous stages to exit before returning.
func (p Pipeline[T]) Seq(ctx context.Context) Stream[T] {
	return func(yield func(T, SizeHint) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		if ctx.Err() != nil {
			return
		}
		p.build(ctx)(func(v T, hint SizeHint) (more bool) {
			defer func() {
				if !more {
					cancel()
				}
			}()
			return ctx.Err() == nil && yield(v, hint)
		})
	}
}

// Async runs the preceding part of the pipeline in a separate goroutine per
// iteration. Values are handed off in order through an unbuffered channel.
// It is equivalent to Buffer(0).
func (p Pipeline[T]) Async() Pipeline[T] {
	return p.Buffer(0)
}

// Buffer runs the preceding part of the pipeline in a separate goroutine per
// iteration and queues up to n values in order. It panics if n is negative.
// Transferred values must remain valid while the upstream produces more values.
func (p Pipeline[T]) Buffer(n int) Pipeline[T] {
	if n < 0 {
		panic("streams: negative buffer capacity")
	}
	return Pipeline[T]{build: func(parent context.Context) Stream[T] {
		return func(yield func(T, SizeHint) bool) {
			ctx, cancel := context.WithCancel(parent)
			if ctx.Err() != nil {
				cancel()
				return
			}
			type item struct {
				value T
				hint  SizeHint
			}
			values := make(chan item, n)
			var producerPanic any
			producerReturned := false
			go func() {
				defer func() {
					producerPanic = recover()
					close(values)
				}()
				p.build(ctx)(func(v T, hint SizeHint) bool {
					if ctx.Err() != nil {
						return false
					}
					select {
					case <-ctx.Done():
						return false
					case values <- item{v, hint}:
						return true
					}
				})
				producerReturned = true
			}()
			consumerReturned := false
			defer func() {
				cancel()
				// Closing values also publishes the producer's exit status.
				for range values {
				}
				if consumerReturned && !producerReturned {
					if producerPanic != nil {
						panic(producerPanic)
					}
					runtime.Goexit()
				}
			}()
		receive:
			for {
				select {
				case <-ctx.Done():
					break receive
				case v, ok := <-values:
					if !ok || ctx.Err() != nil || !yield(v.value, v.hint) {
						break receive
					}
				}
			}
			consumerReturned = true
		}
	}}
}

func pipelineOp[T, R any](p Pipeline[T], op func(Stream[T]) Stream[R]) Pipeline[R] {
	return Pipeline[R]{build: func(ctx context.Context) Stream[R] {
		return stopOnCancel(ctx, op(p.build(ctx)))
	}}
}

func stopOnCancel[T any](ctx context.Context, s Stream[T]) Stream[T] {
	return func(yield func(T, SizeHint) bool) {
		if ctx.Err() == nil {
			s(func(v T, hint SizeHint) bool { return ctx.Err() == nil && yield(v, hint) })
		}
	}
}

// Filter keeps the values for which keep returns true.
func (p Pipeline[T]) Filter(keep func(T) bool) Pipeline[T] {
	return pipelineOp(p, func(s Stream[T]) Stream[T] { return s.Filter(keep) })
}

// Map applies f sequentially with the mapping stage's context.
// It starts no worker goroutines. Use Plain for a function without a context.
func (p Pipeline[T]) Map[R any](f func(context.Context, T) R) Pipeline[R] {
	return p.ParallelMapContext(1, f)
}

// FilterMap yields the result of f for each value where f returns true.
func (p Pipeline[T]) FilterMap[R any](f func(T) (R, bool)) Pipeline[R] {
	return pipelineOp(p, func(s Stream[T]) Stream[R] { return s.FilterMap(f) })
}

// FlatMap yields the elements of each iterator returned by f, in order.
func (p Pipeline[T]) FlatMap[R any](f func(T) iter.Seq[R]) Pipeline[R] {
	return Pipeline[R]{build: func(ctx context.Context) Stream[R] {
		return p.build(ctx).FlatMap(func(v T) iter.Seq[R] {
			return stopOnCancel(ctx, From(f(v))).Seq()
		})
	}}
}

// Chain yields p followed by other if p is exhausted.
func (p Pipeline[T]) Chain(other Pipeline[T]) Pipeline[T] {
	return Pipeline[T]{build: func(ctx context.Context) Stream[T] {
		return p.build(ctx).Chain(other.build(ctx))
	}}
}

// ZipPipeline pairs values from the two inputs in order until either input ends.
// If right ends first, ZipPipeline consumes one unpaired value from left.
func ZipPipeline[L, R any](left Pipeline[L], right Pipeline[R]) Pipeline[Entry[L, R]] {
	return Pipeline[Entry[L, R]]{build: func(ctx context.Context) Stream[Entry[L, R]] {
		return Zip(left.build(ctx), right.build(ctx))
	}}
}

// DistinctBy yields the first value for each key, using Go map key equality.
func (p Pipeline[T]) DistinctBy[K comparable](key func(T) K) Pipeline[T] {
	return pipelineOp(p, func(s Stream[T]) Stream[T] { return s.DistinctBy(key) })
}

// SortedBy yields values in ascending key order, preserving ties.
// Each iteration reads the entire input, then computes each key once.
func (p Pipeline[T]) SortedBy[K cmp.Ordered](key func(T) K) Pipeline[T] {
	return Pipeline[T]{build: func(ctx context.Context) Stream[T] {
		return func(yield func(T, SizeHint) bool) {
			var items []Entry[K, T]
			for v := range p.build(ctx) {
				items = append(items, Entry[K, T]{Value: v})
			}
			// Keep user callbacks out of the sort so cancellation can stop them.
			for i := range items {
				if ctx.Err() != nil {
					return
				}
				items[i].Key = key(items[i].Value)
			}
			if ctx.Err() != nil {
				return
			}
			slices.SortStableFunc(items, func(a, b Entry[K, T]) int {
				return cmp.Compare(a.Key, b.Key)
			})
			for i, item := range items {
				left := len(items) - i - 1
				if ctx.Err() != nil || !yield(item.Value, SizeHint{Lower: left, Upper: left}) {
					return
				}
			}
		}
	}}
}

// Skip drops the first n values.
func (p Pipeline[T]) Skip(n int) Pipeline[T] {
	return pipelineOp(p, func(s Stream[T]) Stream[T] { return s.Skip(n) })
}

// Take yields at most n values. For n <= 0 it skips the source entirely.
func (p Pipeline[T]) Take(n int) Pipeline[T] {
	return pipelineOp(p, func(s Stream[T]) Stream[T] { return s.Take(n) })
}

// TakeWhile yields the initial values that match and stops at the first mismatch.
func (p Pipeline[T]) TakeWhile(match func(T) bool) Pipeline[T] {
	return pipelineOp(p, func(s Stream[T]) Stream[T] { return s.TakeWhile(match) })
}

// SkipWhile skips the matching prefix and yields everything from the first mismatch.
func (p Pipeline[T]) SkipWhile(match func(T) bool) Pipeline[T] {
	return pipelineOp(p, func(s Stream[T]) Stream[T] { return s.SkipWhile(match) })
}
