package streams

import (
	"runtime"
	"sync"
)

// ChannelStage reads from in and writes to out. The pipe owns both channels.
// A stage must finish all sends before returning and must not close either channel.
// The first stage gets a closed input. The last stage normally just consumes input.
type ChannelStage func(in, out chan any)

// ParallelPipe connects concurrently running stages with unbuffered channels.
// Its zero value is ready to use.
type ParallelPipe struct{ stages []ChannelStage }

// NewParallelPipe creates an empty parallel pipe.
func NewParallelPipe() *ParallelPipe { return &ParallelPipe{} }

// AddStage appends stage and returns the same pipe.
func (p *ParallelPipe) AddStage(stage ChannelStage) *ParallelPipe {
	p.stages = append(p.stages, stage)
	return p
}

// Run starts one goroutine per stage and waits for all stages to return.
// If a stage returns early, its remaining input is drained, so sources must
// be finite. Values sent by the final stage are discarded.
func (p *ParallelPipe) Run() {
	runStages(p.stages, false)
}

// SequentialPipe runs one stage at a time, keeping each intermediate output
// in memory until its producer returns. Its zero value is ready to use.
type SequentialPipe struct{ stages []ChannelStage }

// NewSequentialPipe creates an empty sequential pipe.
func NewSequentialPipe() *SequentialPipe { return &SequentialPipe{} }

// AddStage appends stage and returns the same pipe.
func (p *SequentialPipe) AddStage(stage ChannelStage) *SequentialPipe {
	p.stages = append(p.stages, stage)
	return p
}

// Run waits for each stage to finish before starting the next one.
// Values sent by the final stage are discarded.
func (p *SequentialPipe) Run() {
	runStages(p.stages, true)
}

func runStages(stages []ChannelStage, sequential bool) {
	var group sync.WaitGroup
	var first sync.Once
	var failure any
	var aborted bool
	tail := make(chan any)
	close(tail)
	for i, stage := range stages {
		in, out := tail, make(chan any)
		group.Go(func() {
			returned := false
			defer func() {
				if cause := recover(); cause != nil || !returned {
					first.Do(func() { failure, aborted = cause, true })
				}
				// An early return must not strand the preceding sender.
				for range in {
				}
			}()
			defer close(out)
			stage(in, out)
			returned = true
		})
		tail = out
		if sequential && i < len(stages)-1 {
			var values []any
			for v := range out {
				values = append(values, v)
			}
			group.Wait()
			if aborted {
				break
			}
			tail = make(chan any, len(values))
			for _, v := range values {
				tail <- v
			}
			close(tail)
		}
	}
	for range tail {
	}
	group.Wait()
	if aborted {
		if failure != nil {
			panic(failure)
		}
		runtime.Goexit()
	}
}
