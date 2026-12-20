package streams_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/dkoshenkov/streams/v2"
)

func TestTryMapPolicies(t *testing.T) {
	p := streams.From(slices.Values([]string{"1", "bad", "2"})).Pipeline().TryMap(strconv.Atoi).Buffer(2)
	for range 2 {
		got := p.Seq(t.Context()).Collect()
		if len(got) != 3 || got[0].Value != 1 || got[0].Err != nil || !errors.Is(got[1].Err, strconv.ErrSyntax) || got[2].Value != 2 || got[2].Err != nil {
			t.Fatalf("got %#v", got)
		}
	}
	prefix, err := streams.TryCollect(t.Context(), p)
	if !slices.Equal(prefix, []int{1}) || !errors.Is(err, strconv.ErrSyntax) {
		t.Fatalf("got %v, %v", prefix, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if values, err := streams.TryCollect(ctx, p); len(values) != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, %v", values, err)
	}
}

func TestTryCollectCancelsParallelMapUnorderedContext(t *testing.T) {
	parent, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	failure := errors.New("mapping failed")
	slowStarted := make(chan struct{})
	slowStopped := make(chan error, 1)
	successSeen := make(chan struct{})
	p := streams.From(slices.Values([]int{0, 1, 2})).Pipeline().
		ParallelMapUnorderedContext(3, func(ctx context.Context, n int) streams.Result[int] {
			switch n {
			case 0:
				close(slowStarted)
				select {
				case <-ctx.Done():
				case <-parent.Done():
				}
				err := ctx.Err()
				slowStopped <- err
				return streams.Result[int]{Err: err}
			case 1:
				select {
				case <-slowStarted:
				case <-parent.Done():
				}
				return streams.Result[int]{Value: n}
			default:
				select {
				case <-successSeen:
				case <-parent.Done():
				}
				return streams.Result[int]{Err: failure}
			}
		}).Map(func(_ context.Context, result streams.Result[int]) streams.Result[int] {
		if result.Value == 1 && result.Err == nil {
			close(successSeen)
		}
		return result
	})
	values, err := streams.TryCollect(parent, p)
	if got, want := values, []int{1}; !slices.Equal(got, want) || !errors.Is(err, failure) || parent.Err() != nil {
		t.Fatalf("got %v, %v, parent context error %v, want %v and %v", got, err, parent.Err(), want, failure)
	}
	select {
	case slowErr := <-slowStopped:
		if !errors.Is(slowErr, context.Canceled) {
			t.Fatalf("slow callback context error = %v, want context.Canceled", slowErr)
		}
	default:
		t.Fatal("TryCollect returned before the active callback stopped")
	}
}
