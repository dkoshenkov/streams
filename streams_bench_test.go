package streams_test

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dkoshenkov/streams/v2"
)

// Keep the original Any implementation as a benchmark baseline.
func anyViaFind[T any](s streams.Stream[T], match func(T) bool) bool {
	_, ok := s.Find(match)
	return ok
}

func BenchmarkAnyNested(b *testing.B) {
	type response struct{ body *string }
	type endpoint struct {
		request   bool
		responses map[int]response
	}
	items := make([]endpoint, 100)
	for i := range items {
		items[i].responses = map[int]response{200: {}}
	}
	hasBody := func(r response) bool { return r.body != nil }
	for _, first := range []bool{false, true} {
		items[0].request = first
		name := "miss"
		if first {
			name = "first"
		}
		b.Run(name+"/viaFind", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				got := anyViaFind(streams.From(slices.Values(items)), func(e endpoint) bool {
					return e.request || anyViaFind(streams.From(maps.Values(e.responses)), hasBody)
				})
				if got != first {
					b.Fatal(got)
				}
			}
		})
		b.Run(name+"/Any", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				got := streams.From(slices.Values(items)).Any(func(e endpoint) bool {
					return e.request || streams.From(maps.Values(e.responses)).Any(hasBody)
				})
				if got != first {
					b.Fatal(got)
				}
			}
		})
	}
}

func BenchmarkFromSlice(b *testing.B) {
	items := make([]int, 100)
	b.Run("FromValues", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			streams.From(slices.Values(items)).Count()
		}
	})
	b.Run("FromSlice", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			streams.FromSlice(items).Count()
		}
	})
}

func BenchmarkCollectSortedBy(b *testing.B) {
	type endpoint struct{ service, name, method, path string }
	for _, n := range []int{8, 100, 1000} {
		numbers := make([]int, n)
		items := make([]endpoint, n)
		for i := range items {
			numbers[i] = i * 37 % n
			method := "GET"
			if i%4 == 0 {
				method = "POST"
			}
			items[i] = endpoint{"Items", fmt.Sprintf("getItem%03d", numbers[i]), method, fmt.Sprintf("/v1/items/%03d", i)}
		}
		b.Run("int/"+strconv.Itoa(n), func(b *testing.B) {
			benchmarkSort(b, streams.FromSlice(numbers), func(v int) int { return v })
		})
		b.Run("endpoint/"+strconv.Itoa(n), func(b *testing.B) {
			get := streams.FromSlice(items).Filter(func(e endpoint) bool { return e.method == "GET" })
			benchmarkSort(b, get, func(e endpoint) string {
				return strings.Join([]string{e.service, e.name, e.method, e.path}, "|")
			})
		})
	}
}

func benchmarkSort[T any, K cmp.Ordered](b *testing.B, s streams.Stream[T], key func(T) K) {
	run := func(b *testing.B, collect func(func(T) K) []T) {
		b.ReportAllocs()
		for b.Loop() {
			collect(key)
		}
		// Count key calls on a separate pass outside the timed loop.
		calls := 0
		collect(func(v T) K {
			calls++
			return key(v)
		})
		b.ReportMetric(float64(calls), "keys/op")
	}
	b.Run("SortedBy+Collect", func(b *testing.B) {
		run(b, func(f func(T) K) []T { return s.SortedBy(f).Collect() })
	})
	b.Run("CollectSortedBy", func(b *testing.B) {
		run(b, s.CollectSortedBy[K])
	})
}

func BenchmarkCollect(b *testing.B) {
	items := make([]int, 100)
	for i := range items {
		items[i] = i
	}
	b.Run("slice", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			streams.FromSlice(items).Collect()
		}
	})
	b.Run("map", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			streams.FromSlice(items).Map(func(v int) int { return v * 2 }).Collect()
		}
	})
	b.Run("take", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			streams.FromSlice(items).Take(20).Collect()
		}
	})
	for _, n := range []int{0, 1, 25, 75} {
		// Spread n matches across four interleaved groups of 25.
		keep := func(v int) bool { return v%4*25+v/4 < n }
		b.Run("filter"+strconv.Itoa(n), func(b *testing.B) {
			b.Run("Collect", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					streams.FromSlice(items).Filter(keep).Collect()
				}
			})
			b.Run("CollectUpper", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					streams.FromSlice(items).Filter(keep).CollectUpper()
				}
			})
		})
	}
}
