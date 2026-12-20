package streams_test

import (
	"context"
	"errors"
	"iter"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dkoshenkov/streams/v2"
)

func TestPipelineBufferQueuesBeforeConsumerContinues(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	queued := make(chan struct{})
	stopped := make(chan struct{})
	p := streams.From(func(yield func(int) bool) {
		defer close(stopped)
		for i := range 10 {
			if !yield(i) {
				return
			}
			if i == 2 {
				close(queued)
			}
		}
	}).Pipeline().Buffer(2)
	received := false
	for first := range p.Seq(ctx) {
		received = true
		if first != 0 {
			t.Fatalf("first value = %d, want 0", first)
		}
		select {
		case <-queued:
		case <-ctx.Done():
			t.Fatal("producer did not fill the buffer while processing the first value")
		}
		break
	}
	if !received {
		t.Fatal("buffered pipeline produced no values")
	}
	select {
	case <-stopped:
	default:
		t.Fatal("iteration returned before the buffered producer stopped")
	}
}

func TestParallelMapPreservesOrderWithinWindow(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const workers = 2
	const laterInWindow = 2*workers - 1
	windowReady := make(chan struct{})
	var laterMapped atomic.Int32
	p := streams.From(slices.Values([]int{0, 1, 2, 3, 4, 5, 6, 7, 8})).Pipeline().
		ParallelMap(workers, func(n int) string {
			if n == 0 {
				select {
				case <-windowReady:
				case <-ctx.Done():
				}
			} else if laterMapped.Add(1) == laterInWindow {
				close(windowReady)
			}
			return strconv.Itoa(n)
		})
	var got []string
	for value := range p.Seq(ctx) {
		if len(got) == 0 && laterMapped.Load() != laterInWindow {
			t.Fatalf("later calls before first delivery = %d, want %d", laterMapped.Load(), laterInWindow)
		}
		got = append(got, value)
	}
	if !slices.Equal(got, []string{"0", "1", "2", "3", "4", "5", "6", "7", "8"}) || ctx.Err() != nil {
		t.Fatalf("got %v, context error %v", got, ctx.Err())
	}
}

func TestParallelMapTakeStopsUpstreamAndWorkers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	sourceStopped := make(chan struct{})
	workerStarted := make(chan struct{})
	workerStopped := make(chan struct{})
	p := streams.From(func(yield func(int) bool) {
		defer close(sourceStopped)
		for i := 0; ctx.Err() == nil && yield(i); i++ {
		}
	}).Pipeline().Buffer(2).ParallelMap(2, func(n int) int {
		switch n {
		case 0:
			select {
			case <-workerStarted:
			case <-ctx.Done():
			}
		case 1:
			close(workerStarted)
			defer close(workerStopped)
			select {
			case <-sourceStopped:
			case <-ctx.Done():
			}
		}
		return n
	})
	if got := p.Take(1).Seq(ctx).Collect(); !slices.Equal(got, []int{0}) || ctx.Err() != nil {
		t.Fatalf("got %v, context error %v", got, ctx.Err())
	}
	select {
	case <-workerStopped:
	default:
		t.Fatal("iteration returned before the parallel worker stopped")
	}
}

func TestParallelMapUnorderedTakeYieldsReadyValue(t *testing.T) {
	parent, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	inputStopped := make(chan struct{})
	headStarted := make(chan struct{})
	headStopped := make(chan struct{})
	p := streams.FromContext(func(ctx context.Context) iter.Seq[int] {
		return func(yield func(int) bool) {
			defer close(inputStopped)
			if yield(0) && yield(1) {
				<-ctx.Done()
			}
		}
	}).ParallelMapUnordered(2, func(n int) int {
		if n == 0 {
			close(headStarted)
			defer close(headStopped)
			select {
			case <-inputStopped:
			case <-parent.Done():
			}
		} else {
			select {
			case <-headStarted:
			case <-parent.Done():
			}
		}
		return n
	})
	if got := p.Take(1).Seq(parent).Collect(); !slices.Equal(got, []int{1}) || parent.Err() != nil {
		t.Fatalf("got %v, parent context error %v", got, parent.Err())
	}
	select {
	case <-headStopped:
	default:
		t.Fatal("iteration returned before the active callback stopped")
	}
}

func TestParallelMapContextTakeCancelsActiveCall(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ready     int
		unordered bool
	}{
		{name: "ordered", ready: 0},
		{name: "unordered", ready: 1, unordered: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			slowStarted := make(chan struct{})
			slowStopped := make(chan error, 1)
			work := func(ctx context.Context, n int) int {
				if n == tc.ready {
					select {
					case <-slowStarted:
					case <-parent.Done():
					}
					return n
				}
				close(slowStarted)
				select {
				case <-ctx.Done():
					slowStopped <- ctx.Err()
				case <-parent.Done():
					slowStopped <- parent.Err()
				}
				return n
			}
			source := streams.From(slices.Values([]int{0, 1})).Pipeline()
			p := source.ParallelMapContext(2, work)
			if tc.unordered {
				p = source.ParallelMapUnorderedContext(2, work)
			}
			tail := streams.From(slices.Values([]int{2})).Pipeline()
			want := []int{tc.ready, 2}
			if got := p.Take(1).Chain(tail).Seq(parent).Collect(); !slices.Equal(got, want) || parent.Err() != nil {
				t.Fatalf("got %v, want %v, parent context error %v", got, want, parent.Err())
			}
			select {
			case err := <-slowStopped:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("slow callback context error = %v, want context.Canceled", err)
				}
			default:
				t.Fatal("iteration returned before the active callback stopped")
			}
		})
	}
}

func TestParallelMapContextSingleWorkerCancelsStage(t *testing.T) {
	var callbackContext context.Context
	p := streams.From(slices.Values([]int{0, 1})).Pipeline().
		ParallelMapContext(1, func(ctx context.Context, n int) int {
			callbackContext = ctx
			return n
		})
	tail := streams.From(func(yield func(int) bool) {
		if callbackContext == nil || !errors.Is(callbackContext.Err(), context.Canceled) {
			t.Fatal("single-worker context was not canceled before the downstream tail")
		}
		yield(2)
	}).Pipeline()
	if got := p.Take(1).Chain(tail).Seq(t.Context()).Collect(); !slices.Equal(got, []int{0, 2}) {
		t.Fatalf("got %v, want [0 2]", got)
	}
}

func TestParallelMapRelaysWorkerPanic(t *testing.T) {
	failure := errors.New("parallel worker panic")
	p := streams.From(slices.Values([]int{0, 1})).Pipeline().ParallelMap(2, func(n int) int {
		if n == 1 {
			panic(failure)
		}
		return n
	})
	defer func() {
		if got := recover(); got != failure {
			t.Errorf("recovered %v, want %v", got, failure)
		}
	}()
	p.Seq(t.Context()).Collect()
}
