package streams

import (
	"cmp"
	"context"
	"iter"
	"runtime"
)

// Pipeline is a lazy stream with optional asynchronous boundaries.
type Pipeline[T any] struct {
	build func(context.Context) Stream[T]
}

// Pipeline starts a pipeline from s. Use FromContext for sources that need
// cancellation while waiting to yield a value.
func (s Stream[T]) Pipeline() Pipeline[T] {
	return FromContext(func(context.Context) iter.Seq[T] { return iter.Seq[T](s) })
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
	return func(yield func(T) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		if ctx.Err() != nil {
			return
		}
		p.build(ctx)(func(v T) (more bool) {
			defer func() {
				if !more {
					cancel()
				}
			}()
			return ctx.Err() == nil && yield(v)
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
		return func(yield func(T) bool) {
			ctx, cancel := context.WithCancel(parent)
			if ctx.Err() != nil {
				cancel()
				return
			}
			values := make(chan T, n)
			var producerPanic any
			producerReturned := false
			go func() {
				defer func() {
					producerPanic = recover()
					close(values)
				}()
				p.build(ctx)(func(v T) bool {
					if ctx.Err() != nil {
						return false
					}
					select {
					case <-ctx.Done():
						return false
					case values <- v:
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
					if !ok || ctx.Err() != nil || !yield(v) {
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
	return func(yield func(T) bool) {
		if ctx.Err() == nil {
			s(func(v T) bool { return ctx.Err() == nil && yield(v) })
		}
	}
}

// Filter keeps the values for which keep returns true.
func (p Pipeline[T]) Filter(keep func(T) bool) Pipeline[T] {
	return pipelineOp(p, func(s Stream[T]) Stream[T] { return s.Filter(keep) })
}

// Map applies f to each value.
func (p Pipeline[T]) Map[R any](f func(T) R) Pipeline[R] {
	return pipelineOp(p, func(s Stream[T]) Stream[R] { return s.Map(f) })
}

// FilterMap yields the result of f for each value where f returns true.
func (p Pipeline[T]) FilterMap[R any](f func(T) (R, bool)) Pipeline[R] {
	return pipelineOp(p, func(s Stream[T]) Stream[R] { return s.FilterMap(f) })
}

// FlatMap yields the elements of each iterator returned by f, in order.
func (p Pipeline[T]) FlatMap[R any](f func(T) iter.Seq[R]) Pipeline[R] {
	return Pipeline[R]{build: func(ctx context.Context) Stream[R] {
		return p.build(ctx).FlatMap(func(v T) iter.Seq[R] {
			return iter.Seq[R](stopOnCancel(ctx, From(f(v))))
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
// Each iteration reads the entire input before yielding the first value.
func (p Pipeline[T]) SortedBy[K cmp.Ordered](key func(T) K) Pipeline[T] {
	return pipelineOp(p, func(s Stream[T]) Stream[T] { return s.SortedBy(key) })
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
