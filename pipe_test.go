package streams_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/dkoshenkov/streams/v2"
)

func ExampleParallelPipe() {
	read := func(_, out chan any) {
		out <- "  Alice "
		out <- " Bob "
	}
	var normalize streams.ChannelStage = func(in, out chan any) {
		for v := range in {
			out <- strings.TrimSpace(v.(string))
		}
	}
	printNames := func(in, _ chan any) {
		for name := range in {
			fmt.Println(name)
		}
	}
	streams.NewParallelPipe().AddStage(read).AddStage(normalize).AddStage(printNames).Run()
	// Output:
	// Alice
	// Bob
}

func TestParallelPipeHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		received := make(chan struct{})
		var link chan any
		streams.NewParallelPipe().AddStage(func(in, out chan any) {
			if _, ok := <-in; ok {
				t.Error("first input should be closed")
			}
			link = out
			out <- 1
			<-received // The receiver must run before this stage returns.
			out <- 2
		}).AddStage(func(in, out chan any) {
			first := <-in
			if first != 1 || in != link || cap(in) != 0 || cap(out) != 0 {
				t.Error("expected a direct unbuffered handoff")
			}
			close(received)
			out <- first // Even the last stage can send without blocking forever.
		}).Run() // Returning after one value must release the second send.
	})
}

func TestSequentialPipeOrder(t *testing.T) {
	var events []string
	p := streams.NewSequentialPipe().AddStage(func(_, out chan any) {
		out <- 1
		out <- 2
		events = append(events, "read done")
	}).AddStage(func(in, out chan any) {
		events = append(events, "map start")
		for v := range in {
			out <- fmt.Sprint(v)
		}
		events = append(events, "map done")
	}).AddStage(func(in, _ chan any) {
		events = append(events, "save start")
		for v := range in {
			events = append(events, v.(string))
		}
	})
	want := []string{"read done", "map start", "map done", "save start", "1", "2"}
	for range 2 {
		p.Run()
		if !slices.Equal(events, want) {
			t.Fatalf("got %v, want %v", events, want)
		}
		events = nil
	}
}

func TestPipePanic(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			finished := make(chan struct{})
			read := func(_, out chan any) {
				defer close(finished)
				for i := range 10 {
					out <- i
				}
			}
			fail := func(in, _ chan any) {
				<-in
				panic("failed")
			}
			last := func(in, _ chan any) {
				if !parallel {
					t.Error("sequential pipe continued after panic")
				}
				for range in {
				}
			}
			defer func() {
				if got := recover(); got != "failed" {
					t.Errorf("recovered %v", got)
				}
				select {
				case <-finished:
				default:
					t.Error("Run returned before the source finished")
				}
			}()
			if parallel {
				streams.NewParallelPipe().AddStage(read).AddStage(fail).AddStage(last).Run()
			} else {
				streams.NewSequentialPipe().AddStage(read).AddStage(fail).AddStage(last).Run()
			}
		})
	}
}

func BenchmarkPipe(b *testing.B) {
	for _, n := range []int{64, 65536} {
		read := func(_, out chan any) {
			for range n {
				out <- 1 // Keep per-value allocations out of the measurement.
			}
		}
		relay := func(in, out chan any) {
			for v := range in {
				out <- v
			}
		}
		count := 0
		save := func(in, _ chan any) {
			for range in {
				count++
			}
		}
		parallel := streams.NewParallelPipe().AddStage(read).AddStage(relay).AddStage(save)
		sequential := streams.NewSequentialPipe().AddStage(read).AddStage(relay).AddStage(save)
		for _, mode := range []struct {
			name string
			run  func()
		}{{"parallel", parallel.Run}, {"sequential", sequential.Run}} {
			b.Run(fmt.Sprintf("%s/%d", mode.name, n), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					count = 0
					mode.run()
					if count != n {
						b.Fatalf("got %d values, want %d", count, n)
					}
				}
			})
		}
	}
}
