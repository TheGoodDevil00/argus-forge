package data

import (
	"context"
	"fmt"
	"sync"

	"github.com/TheGoodDevil00/argus-forge/go/core"
)

type pipelineStage struct {
	name        string
	fn          func(context.Context, any) (any, error)
	concurrency int
}

// PipelineBuilder constructs bounded multi-stage concurrent pipelines with backpressure and abort-safe cancellation.
type PipelineBuilder struct {
	bufferSize int
	stages     []pipelineStage
}

// NewPipelineBuilder creates a PipelineBuilder with bounded channel bufferSize between stages.
func NewPipelineBuilder(bufferSize int) (*PipelineBuilder, error) {
	if bufferSize == 0 {
		bufferSize = 64
	}
	if bufferSize < 1 {
		return nil, core.ConfigurationError("buffer_size must be >= 1", map[string]any{"buffer_size": bufferSize})
	}
	return &PipelineBuilder{bufferSize: bufferSize}, nil
}

// Map appends a concurrent transform stage to the pipeline.
func (pb *PipelineBuilder) Map(
	name string,
	concurrency int,
	fn func(context.Context, any) (any, error),
) (*PipelineBuilder, error) {
	if concurrency == 0 {
		concurrency = 1
	}
	if concurrency < 1 {
		return nil, core.ConfigurationError("Stage concurrency must be >= 1", map[string]any{"concurrency": concurrency})
	}
	if fn == nil {
		return nil, core.ConfigurationError("Stage transform fn must be non-nil", nil)
	}
	if name == "" {
		name = fmt.Sprintf("stage_%d", len(pb.stages))
	}
	pb.stages = append(pb.stages, pipelineStage{
		name:        name,
		fn:          fn,
		concurrency: concurrency,
	})
	return pb, nil
}

// Run executes the pipeline over source channel, invoking sink if non-nil or collecting outputs in a slice.
func (pb *PipelineBuilder) Run(
	ctx context.Context,
	source <-chan any,
	sink func(context.Context, any) error,
) ([]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var errOnce sync.Once
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	channels := make([]chan any, len(pb.stages)+1)
	for i := range channels {
		channels[i] = make(chan any, pb.bufferSize)
	}

	var wg sync.WaitGroup

	// Producer stage
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(channels[0])
		for {
			select {
			case <-runCtx.Done():
				return
			case item, ok := <-source:
				if !ok {
					return
				}
				select {
				case channels[0] <- item:
				case <-runCtx.Done():
					return
				}
			}
		}
	}()

	// Transform stages
	for i, st := range pb.stages {
		inCh := channels[i]
		outCh := channels[i+1]
		var stageWG sync.WaitGroup
		stageWG.Add(st.concurrency)
		for w := 0; w < st.concurrency; w++ {
			go func(fn func(context.Context, any) (any, error)) {
				defer stageWG.Done()
				for {
					select {
					case <-runCtx.Done():
						return
					case item, ok := <-inCh:
						if !ok {
							return
						}
						res, err := fn(runCtx, item)
						if err != nil {
							recordErr(err)
							return
						}
						select {
						case outCh <- res:
						case <-runCtx.Done():
							return
						}
					}
				}
			}(st.fn)
		}
		wg.Add(1)
		go func(swg *sync.WaitGroup, ch chan any) {
			defer wg.Done()
			swg.Wait()
			close(ch)
		}(&stageWG, outCh)
	}

	// Consumer / sink stage
	var results []any
	var resMu sync.Mutex
	lastCh := channels[len(channels)-1]
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-runCtx.Done():
				return
			case item, ok := <-lastCh:
				if !ok {
					return
				}
				if sink != nil {
					if err := sink(runCtx, item); err != nil {
						recordErr(err)
						return
					}
				} else {
					resMu.Lock()
					results = append(results, item)
					resMu.Unlock()
				}
			}
		}
	}()

	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, core.OperationCanceledError("Pipeline canceled", nil, err)
	}
	return results, nil
}
