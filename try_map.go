package streams

import "context"

// Result holds the value and error returned by a transformation.
type Result[T any] struct {
	Value T
	Err   error
}

// TryMap applies f to each input and yields its result, including any error.
// An error is yielded as a value and iteration can continue.
func (p Pipeline[T]) TryMap[R any](f func(T) (R, error)) Pipeline[Result[R]] {
	return p.Map(func(_ context.Context, v T) Result[R] {
		value, err := f(v)
		return Result[R]{Value: value, Err: err}
	})
}

// TryCollect collects successful values until the first error in iteration
// order. It returns the successful prefix and that error, or ctx.Err() if
// iteration ends without yielding an error.
func TryCollect[T any](ctx context.Context, p Pipeline[Result[T]]) ([]T, error) {
	var values []T
	for result := range p.Seq(ctx) {
		if result.Err != nil {
			return values, result.Err
		}
		values = append(values, result.Value)
	}
	return values, ctx.Err()
}
