package streams_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/dkoshenkov/streams/v2"
)

func BenchmarkPipeline(b *testing.B) {
	workloads := []struct {
		name                                   string
		filterRounds, mapRounds, consumeRounds int
		wait                                   time.Duration
	}{
		{name: "cheap"},
		{name: "balanced-32", filterRounds: 32, mapRounds: 64},
		{name: "balanced-128", filterRounds: 128, mapRounds: 256},
		{name: "balanced-512", filterRounds: 512, mapRounds: 1024},
		{name: "balanced-2048", filterRounds: 2048, mapRounds: 4096},
		{name: "balanced-4096", filterRounds: 4096, mapRounds: 8192},
		{name: "balanced-6144", filterRounds: 6144, mapRounds: 12288},
		{name: "balanced-8192", filterRounds: 8192, mapRounds: 16384},
		{name: "balanced-32768", filterRounds: 32768, mapRounds: 65536},
		{name: "filter-heavy", filterRounds: 2048},
		{name: "map-heavy", mapRounds: 4096},
		{name: "map-and-consumer", mapRounds: 4096, consumeRounds: 4096},
		{name: "heavy-map-and-consumer", mapRounds: 16384, consumeRounds: 16384},
		{name: "all-heavy", filterRounds: 2048, mapRounds: 4096, consumeRounds: 4096},
		{name: "blocking-filter-and-map", wait: 250 * time.Microsecond},
	}
	for _, work := range workloads {
		b.Run(work.name, func(b *testing.B) {
			count := 512
			if work.wait != 0 {
				count = 32
			}
			input := make([]uint64, count)
			var want uint64
			for i := range input {
				v := uint64(i + 1)
				input[i] = v
				if mixBenchmarkValue(v, work.filterRounds)&1 == 0 {
					mapped := mixBenchmarkValue(v, work.mapRounds)
					want += mixBenchmarkValue(mapped, work.consumeRounds)
				}
			}
			keep := func(v uint64) bool {
				if work.wait != 0 {
					time.Sleep(work.wait)
				}
				return mixBenchmarkValue(v, work.filterRounds)&1 == 0
			}
			mapValue := func(v uint64) uint64 {
				if work.wait != 0 {
					time.Sleep(work.wait)
				}
				return mixBenchmarkValue(v, work.mapRounds)
			}
			ctx := context.Background()
			source := streams.From(slices.Values(input))
			filtered := source.Pipeline().Filter(keep)
			mapWithContext := streams.Plain(mapValue)
			mapped := filtered.Map(mapWithContext)
			variants := []struct {
				name string
				seq  streams.Stream[uint64]
			}{
				{"stream", source.Filter(keep).Map(mapValue)},
				{"pipeline", mapped.Seq(ctx)},
				{"async-after-filter", filtered.Async().Map(mapWithContext).Seq(ctx)},
				{"async-after-map", mapped.Async().Seq(ctx)},
				{"async-after-both", filtered.Async().Map(mapWithContext).Async().Seq(ctx)},
				{"buffer16-after-filter", filtered.Buffer(16).Map(mapWithContext).Seq(ctx)},
				{"batch8-async", filtered.Batch(8).Async().FlatMap(slices.Values).Map(mapWithContext).Seq(ctx)},
				{"batch32-async", filtered.Batch(32).Async().FlatMap(slices.Values).Map(mapWithContext).Seq(ctx)},
				{"batch128-async", filtered.Batch(128).Async().FlatMap(slices.Values).Map(mapWithContext).Seq(ctx)},
				{"batch32-sync", filtered.Batch(32).FlatMap(slices.Values).Map(mapWithContext).Seq(ctx)},
				{"batch8-after-map", mapped.Batch(8).Async().FlatMap(slices.Values).Seq(ctx)},
				{"batch32-after-map", mapped.Batch(32).Async().FlatMap(slices.Values).Seq(ctx)},
				{"buffer16-after-map", mapped.Buffer(16).Seq(ctx)},
				{"buffer16-after-both", filtered.Buffer(16).Map(mapWithContext).Buffer(16).Seq(ctx)},
				{"parallel-map-2", filtered.ParallelMap(2, mapValue).Seq(ctx)},
				{"parallel-map-4", filtered.ParallelMap(4, mapValue).Seq(ctx)},
				{"parallel-map-unordered-2", filtered.ParallelMapUnordered(2, mapValue).Seq(ctx)},
				{"parallel-map-unordered-4", filtered.ParallelMapUnordered(4, mapValue).Seq(ctx)},
			}
			for _, variant := range variants {
				b.Run(variant.name, func(b *testing.B) {
					b.ReportAllocs()
					var got uint64
					var firstReady time.Duration
					for b.Loop() {
						got = 0
						first := true
						started := time.Now()
						for v := range variant.seq {
							if first {
								firstReady += time.Since(started)
								first = false
							}
							got += mixBenchmarkValue(v, work.consumeRounds)
						}
					}
					if got != want {
						b.Fatalf("checksum = %d, want %d", got, want)
					}
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(count), "ns/input")
					b.ReportMetric(float64(firstReady.Nanoseconds())/float64(b.N), "ns/first-yield")
				})
			}
		})
	}
}

func mixBenchmarkValue(v uint64, rounds int) uint64 {
	for range rounds {
		v ^= v >> 13
		v *= 0x9e3779b185ebca87
		v ^= v >> 31
	}
	return v
}
