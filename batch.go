package streams

// Batch groups consecutive values into independent slices of at most n items.
// A partial batch is yielded when the input ends. It panics if n is nonpositive.
func (p Pipeline[T]) Batch[B []T](n int) Pipeline[B] {
	if n <= 0 {
		panic("streams: Batch requires a positive size")
	}
	return pipelineOp(p, func(s Stream[T]) Stream[B] {
		return func(yield func(B) bool) {
			var batch B
			for v := range s {
				if batch == nil {
					batch = make(B, 0, n)
				}
				batch = append(batch, v)
				if len(batch) == n {
					if !yield(batch) {
						return
					}
					batch = nil
				}
			}
			if len(batch) != 0 {
				yield(batch)
			}
		}
	})
}
