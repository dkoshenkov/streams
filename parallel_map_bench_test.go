package streams_test

import (
	"context"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dkoshenkov/streams/v2"
)

func BenchmarkParallelMapSkew(b *testing.B) {
	const count = 32
	workloads := []struct {
		name         string
		slowAt       []int
		slowDuration time.Duration
		consumerWait time.Duration
	}{
		{name: "uniform"},
		{name: "slow-first", slowAt: []int{0}, slowDuration: 20 * time.Millisecond},
		{name: "slow-last", slowAt: []int{count - 1}, slowDuration: 20 * time.Millisecond},
		{name: "mixed-front", slowAt: []int{0, 1, 2, 3}, slowDuration: 8 * time.Millisecond},
		{name: "mixed-same-worker", slowAt: []int{0, 8, 16, 24}, slowDuration: 8 * time.Millisecond},
		{name: "slow-first-with-consumer", slowAt: []int{0}, slowDuration: 20 * time.Millisecond, consumerWait: time.Millisecond},
		{name: "slow-last-with-consumer", slowAt: []int{count - 1}, slowDuration: 20 * time.Millisecond, consumerWait: time.Millisecond},
	}
	input := make([]int, count)
	for i := range input {
		input[i] = i
	}
	source := streams.From(slices.Values(input)).Pipeline()
	for _, work := range workloads {
		b.Run(work.name, func(b *testing.B) {
			durations := make([]time.Duration, count)
			for i := range durations {
				durations[i] = time.Millisecond
			}
			for _, i := range work.slowAt {
				durations[i] = work.slowDuration
			}
			for _, workers := range []int{2, 4, 8} {
				for _, ordered := range []bool{true, false} {
					name := "workers-" + strconv.Itoa(workers)
					if !ordered {
						name += "-unordered"
					}
					b.Run(name, func(b *testing.B) {
						benchmarkParallelMapping(b, source, workers, ordered, durations, work.consumerWait)
					})
				}
			}
		})
	}
}

func benchmarkParallelMapping(b *testing.B, source streams.Pipeline[int], workers int, ordered bool, durations []time.Duration, consumerWait time.Duration) {
	var started time.Time
	var firstReady, completed atomic.Int64
	work := func(i int) int {
		time.Sleep(durations[i])
		if firstReady.Load() == 0 {
			firstReady.CompareAndSwap(0, time.Since(started).Nanoseconds())
		}
		completed.Add(1)
		return i
	}
	p := source.ParallelMap(workers, work)
	if !ordered {
		p = source.ParallelMapUnordered(workers, work)
	}
	seq := p.Seq(context.Background())
	seen := make([]bool, len(durations))

	var readyTime, yieldTime time.Duration
	var readyBeforeFirst int64
	for b.Loop() {
		firstReady.Store(0)
		completed.Store(0)
		clear(seen)
		started = time.Now()
		count := 0
		for i := range seq {
			if count == 0 {
				yieldTime += time.Since(started)
				readyBeforeFirst += completed.Load() - 1
			}
			if i < 0 || i >= len(seen) || seen[i] {
				b.Fatalf("unexpected or repeated value %d", i)
			}
			seen[i] = true
			if ordered && i != count {
				b.Fatalf("value = %d, want %d", i, count)
			}
			count++
			if consumerWait != 0 {
				time.Sleep(consumerWait)
			}
		}
		if count != len(durations) {
			b.Fatalf("got %d values, want %d", count, len(durations))
		}
		readyTime += time.Duration(firstReady.Load())
	}
	b.ReportMetric(float64(readyTime)/float64(b.N)/float64(time.Millisecond), "ms/first-ready")
	b.ReportMetric(float64(yieldTime)/float64(b.N)/float64(time.Millisecond), "ms/first-yield")
	b.ReportMetric(float64(readyBeforeFirst)/float64(b.N), "ready-before-first/op")
}

func BenchmarkParallelMapTakeFirst(b *testing.B) {
	for _, slowDelay := range []time.Duration{20 * time.Millisecond, 100 * time.Millisecond} {
		b.Run("slow-"+slowDelay.String(), func(b *testing.B) {
			b.Run("unordered", func(b *testing.B) {
				benchmarkParallelMapTakeFirst(b, slowDelay, false)
			})
			b.Run("unordered-context", func(b *testing.B) {
				benchmarkParallelMapTakeFirst(b, slowDelay, true)
			})
		})
	}
}

func benchmarkParallelMapTakeFirst(b *testing.B, slowDelay time.Duration, withContext bool) {
	parent := context.Background()
	var slowStarted chan struct{}
	var slowErr error
	var fastReady time.Time
	work := func(ctx context.Context, n int) int {
		if n == 0 {
			timer := time.NewTimer(slowDelay)
			defer timer.Stop()
			close(slowStarted)
			select {
			case <-timer.C:
				slowErr = nil
			case <-ctx.Done():
				slowErr = ctx.Err()
			}
			return n
		}
		<-slowStarted
		time.Sleep(time.Millisecond)
		fastReady = time.Now()
		return n
	}
	source := streams.From(slices.Values([]int{0, 1})).Pipeline()
	p := source.ParallelMapUnordered(2, func(n int) int { return work(parent, n) })
	var wantErr error
	if withContext {
		p = source.ParallelMapUnorderedContext(2, work)
		wantErr = context.Canceled
	}
	seq := p.Seq(parent).Take(1)
	want := []int{1}
	var readyTime, collectTime time.Duration
	for b.Loop() {
		slowStarted = make(chan struct{})
		started := time.Now()
		got := seq.Collect()
		collectTime += time.Since(started)
		if !slices.Equal(got, want) || slowErr != wantErr {
			b.Fatalf("got %v, slow callback error %v, want %v and %v", got, slowErr, want, wantErr)
		}
		readyTime += fastReady.Sub(started)
	}
	b.ReportMetric(float64(readyTime)/float64(b.N)/float64(time.Millisecond), "ms/fast-ready")
	b.ReportMetric(float64(collectTime)/float64(b.N)/float64(time.Millisecond), "ms/collect")
}
