// Package streams provides lazy, chainable operations on Go iterators.
package streams

import (
	"cmp"
	"iter"
	"math"
	"slices"
	"sort"
)

// SizeHint bounds the number of values remaining after the current value
// if iteration runs to completion without cancellation. Lower is nonnegative.
// Upper is -1 when no upper bound is known.
// Equal bounds give the exact remaining count.
type SizeHint struct {
	Lower int
	Upper int
}

// minUpper treats an unknown upper bound as unbounded.
func minUpper(a, b int) int {
	if a < 0 {
		return b
	}
	if b < 0 {
		return a
	}
	return min(a, b)
}

// Stream yields values in the first range variable and optional size hints
// in the second. Use Seq to pass just the values to an iter.Seq consumer.
type Stream[T any] iter.Seq2[T, SizeHint]

// Entry holds both values yielded by a two-value iterator.
type Entry[K, V any] struct {
	Key   K
	Value V
}

// From wraps a single-value iterator of unknown length.
func From[T any](seq iter.Seq[T]) Stream[T] {
	return func(yield func(T, SizeHint) bool) {
		seq(func(v T) bool { return yield(v, SizeHint{Upper: -1}) })
	}
}

// Seq returns a lazy iterator over the values without size hints.
func (s Stream[T]) Seq() iter.Seq[T] {
	return func(yield func(T) bool) {
		s(func(v T, _ SizeHint) bool { return yield(v) })
	}
}

// FromSlice iterates over items without copying them. Changes to elements of
// the original slice are visible on subsequent iterations.
func FromSlice[T any](items []T) Stream[T] {
	return func(yield func(T, SizeHint) bool) {
		for i, v := range items {
			left := len(items) - i - 1
			if !yield(v, SizeHint{Lower: left, Upper: left}) {
				return
			}
		}
	}
}

// From2 wraps a two-value iterator as a stream of entries.
func From2[K, V any](seq iter.Seq2[K, V]) Stream[Entry[K, V]] {
	return func(yield func(Entry[K, V], SizeHint) bool) {
		seq(func(k K, v V) bool {
			return yield(Entry[K, V]{Key: k, Value: v}, SizeHint{Upper: -1})
		})
	}
}

// Zip pairs values from left and right in order until either stream ends.
// If right ends first, Zip consumes one unpaired value from left.
func Zip[L, R any](left Stream[L], right Stream[R]) Stream[Entry[L, R]] {
	return func(yield func(Entry[L, R], SizeHint) bool) {
		next, stop := iter.Pull2(iter.Seq2[R, SizeHint](right))
		defer stop()
		for k, l := range left {
			v, r, ok := next()
			if !ok {
				return
			}
			hint := SizeHint{Lower: min(l.Lower, r.Lower), Upper: minUpper(l.Upper, r.Upper)}
			if !yield(Entry[L, R]{Key: k, Value: v}, hint) {
				return
			}
		}
	}
}

// Filter keeps the values for which keep returns true.
func (s Stream[T]) Filter(keep func(T) bool) Stream[T] {
	return func(yield func(T, SizeHint) bool) {
		for v, hint := range s {
			if keep(v) && !yield(v, SizeHint{Upper: hint.Upper}) {
				return
			}
		}
	}
}

// Map applies f to each value.
func (s Stream[T]) Map[R any](f func(T) R) Stream[R] {
	return func(yield func(R, SizeHint) bool) {
		for v, hint := range s {
			if !yield(f(v), hint) {
				return
			}
		}
	}
}

// FilterMap yields the result of f for each value where f returns true.
func (s Stream[T]) FilterMap[R any](f func(T) (R, bool)) Stream[R] {
	return func(yield func(R, SizeHint) bool) {
		for v, hint := range s {
			if result, ok := f(v); ok && !yield(result, SizeHint{Upper: hint.Upper}) {
				return
			}
		}
	}
}

// FlatMap yields the elements of each iterator returned by f, in order.
func (s Stream[T]) FlatMap[R any](f func(T) iter.Seq[R]) Stream[R] {
	return func(yield func(R, SizeHint) bool) {
		for v := range s {
			for item := range f(v) {
				if !yield(item, SizeHint{Upper: -1}) {
					return
				}
			}
		}
	}
}

// Chain yields s followed by other. It starts other only if s was exhausted.
func (s Stream[T]) Chain(other Stream[T]) Stream[T] {
	return func(yield func(T, SizeHint) bool) {
		for v, hint := range s {
			if !yield(v, SizeHint{Lower: hint.Lower, Upper: -1}) {
				return
			}
		}
		other(yield)
	}
}

// DistinctBy yields the first value for each key, using Go map key equality.
func (s Stream[T]) DistinctBy[K comparable](key func(T) K) Stream[T] {
	return func(yield func(T, SizeHint) bool) {
		seen := make(map[K]struct{})
		for v, hint := range s {
			k := key(v)
			if _, ok := seen[k]; ok {
				continue
			}
			seen[k] = struct{}{}
			if !yield(v, SizeHint{Upper: hint.Upper}) {
				return
			}
		}
	}
}

// SortedBy yields values in ascending key order, preserving ties.
// Each iteration reads the entire source before yielding the first value.
func (s Stream[T]) SortedBy[K cmp.Ordered](key func(T) K) Stream[T] {
	return func(yield func(T, SizeHint) bool) {
		values := s.Collect()
		slices.SortStableFunc(values, func(a, b T) int {
			return cmp.Compare(key(a), key(b))
		})
		FromSlice(values)(yield)
	}
}

// Skip drops the first n values. For n <= 0 it returns the original stream.
func (s Stream[T]) Skip(n int) Stream[T] {
	if n <= 0 {
		return s
	}
	return func(yield func(T, SizeHint) bool) {
		left := n
		for v, hint := range s {
			if left > 0 {
				left--
				continue
			}
			if !yield(v, hint) {
				return
			}
		}
	}
}

// Take yields at most n values. For n <= 0 it skips the source entirely.
func (s Stream[T]) Take(n int) Stream[T] {
	return func(yield func(T, SizeHint) bool) {
		if n <= 0 {
			return
		}
		left := n
		for v, hint := range s {
			left--
			hint.Lower = min(hint.Lower, left)
			hint.Upper = minUpper(hint.Upper, left)
			if !yield(v, hint) || left == 0 {
				return
			}
		}
	}
}

// TakeWhile yields the initial values that match and stops at the first mismatch.
func (s Stream[T]) TakeWhile(match func(T) bool) Stream[T] {
	return func(yield func(T, SizeHint) bool) {
		for v, hint := range s {
			if !match(v) || !yield(v, SizeHint{Upper: hint.Upper}) {
				return
			}
		}
	}
}

// SkipWhile skips the matching prefix and yields everything from the first mismatch.
func (s Stream[T]) SkipWhile(match func(T) bool) Stream[T] {
	return func(yield func(T, SizeHint) bool) {
		skipping := true
		for v, hint := range s {
			if skipping && match(v) {
				continue
			}
			skipping = false
			if !yield(v, hint) {
				return
			}
		}
	}
}

// Find returns the first matching value, or the zero value and false.
func (s Stream[T]) Find(match func(T) bool) (T, bool) {
	for v := range s {
		if match(v) {
			return v, true
		}
	}
	var zero T
	return zero, false
}

// Any reports whether at least one value matches.
func (s Stream[T]) Any(match func(T) bool) bool {
	// A direct loop lets the compiler inline nested searches (BenchmarkAnyNested).
	for v := range s {
		if match(v) {
			return true
		}
	}
	return false
}

// All reports whether every value matches. It returns true for an empty stream.
func (s Stream[T]) All(match func(T) bool) bool {
	for v := range s {
		if !match(v) {
			return false
		}
	}
	return true
}

// Count returns the number of values in the stream.
func (s Stream[T]) Count() int {
	n := 0
	for range s {
		n++
	}
	return n
}

// CountBy counts the values for each key. An empty stream returns an empty map.
func (s Stream[T]) CountBy[K comparable](key func(T) K) map[K]int {
	counts := make(map[K]int)
	for v := range s {
		counts[key(v)]++
	}
	return counts
}

// MinBy returns the first value with the smallest key in cmp.Compare order.
// For an empty stream it returns the zero value and false.
func (s Stream[T]) MinBy[K cmp.Ordered](key func(T) K) (T, bool) {
	return extremeBy(s, key, -1)
}

// MaxBy returns the first value with the largest key in cmp.Compare order.
// For an empty stream it returns the zero value and false.
func (s Stream[T]) MaxBy[K cmp.Ordered](key func(T) K) (T, bool) {
	return extremeBy(s, key, 1)
}

func extremeBy[T any, K cmp.Ordered](s Stream[T], key func(T) K, direction int) (T, bool) {
	var best T
	var bestKey K
	found := false
	for v := range s {
		k := key(v)
		if !found || cmp.Compare(k, bestKey) == direction {
			best, bestKey, found = v, k, true
		}
	}
	return best, found
}

// TryForEach calls f in iteration order, stopping and returning its first error.
func (s Stream[T]) TryForEach(f func(T) error) error {
	for v := range s {
		if err := f(v); err != nil {
			return err
		}
	}
	return nil
}

// Partition collects matching and remaining values into two slices, preserving order.
func (s Stream[T]) Partition(match func(T) bool) (matching, remaining []T) {
	for v := range s {
		if match(v) {
			matching = append(matching, v)
		} else {
			remaining = append(remaining, v)
		}
	}
	return matching, remaining
}

// Fold applies f to the accumulator and each value in iteration order.
// For an empty stream it returns initial.
func (s Stream[T]) Fold[A any](initial A, f func(A, T) A) A {
	acc := initial
	for v := range s {
		acc = f(acc, v)
	}
	return acc
}

// GroupBy collects values by key, preserving iteration order within each group.
// An empty stream returns an empty, writable map.
func (s Stream[T]) GroupBy[K comparable](key func(T) K) map[K][]T {
	groups := make(map[K][]T)
	for v := range s {
		k := key(v)
		groups[k] = append(groups[k], v)
	}
	return groups
}

// Collect returns the values in iteration order, or nil for an empty stream.
// It reserves space for the first value and the guaranteed remaining values.
func (s Stream[T]) Collect() []T {
	return s.collect(false)
}

// CollectUpper reserves space for the first value and its upper bound on
// remaining values. Use it only when the bound is affordable and fairly tight.
// If the upper bound is unknown, it uses the lower bound like Collect.
func (s Stream[T]) CollectUpper() []T {
	return s.collect(true)
}

func (s Stream[T]) collect(upper bool) []T {
	var values []T
	for v, hint := range s {
		if values == nil {
			left := hint.Lower
			if upper && hint.Upper >= 0 {
				left = hint.Upper
			}
			// A custom source can report a bound that overflows when we add v.
			if left > 0 && left < math.MaxInt {
				values = make([]T, 0, left+1)
			}
		}
		values = append(values, v)
	}
	return values
}

// CollectSortedBy returns a new slice in ascending key order, preserving ties.
// It calls key once per element in input order and returns nil for an empty stream.
func (s Stream[T]) CollectSortedBy[K cmp.Ordered](key func(T) K) []T {
	values := s.Collect()
	switch len(values) {
	case 0:
		return nil
	case 1:
		key(values[0])
		return values
	}
	keys := make([]K, len(values))
	for i, v := range values {
		keys[i] = key(v)
	}
	sort.Stable(&keyedSlice[T, K]{values, keys})
	return values
}

// keyedSlice keeps cached keys aligned with the result as it is sorted.
type keyedSlice[T any, K cmp.Ordered] struct {
	values []T
	keys   []K
}

func (s *keyedSlice[T, K]) Len() int           { return len(s.values) }
func (s *keyedSlice[T, K]) Less(i, j int) bool { return cmp.Less(s.keys[i], s.keys[j]) }

func (s *keyedSlice[T, K]) Swap(i, j int) {
	s.values[i], s.values[j] = s.values[j], s.values[i]
	s.keys[i], s.keys[j] = s.keys[j], s.keys[i]
}
