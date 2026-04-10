package writer

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	"github.com/ymz-ncnk/mok"
)

func CaseCloseSuccess(t *testing.T) CloseTestCase {
	name := "Should successfully close writer and all workers"

	var (
		wf = mocks.NewWorkerFactoryMock()
		w0 = mocks.NewWorkerMock()
		w1 = mocks.NewWorkerMock()
	)

	wf.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w0, nil
		},
	).RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w1, nil
		},
	)
	w0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			defer wg.Done()
			<-ctx.Done()
		},
	)
	w1.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			defer wg.Done()
			<-ctx.Done()
		},
	)
	return CloseTestCase{
		Name: name,
		Setup: CloseSetup{
			NodeID:         "node-0",
			Common:         common.DefaultOptions(),
			PartitionCount: 2,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: CloseParams{
			Timeout: time.Second,
		},
		Want: CloseWant{
			Error: nil,
			Mocks: []*mok.Mock{wf.Mock, w0.Mock, w1.Mock},
		},
	}
}

func CaseCloseTimeout(t *testing.T) CloseTestCase {
	name := "Should return error if workers fail to stop within timeout"

	var (
		timeout     = 50 * time.Millisecond
		wf          = mocks.NewWorkerFactoryMock()
		w0          = mocks.NewWorkerMock()
		expectedErr = wrtr.NewCloseInterruptedError(context.DeadlineExceeded)
	)

	wf.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w0, nil
		},
	)
	w0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			<-ctx.Done()
			time.Sleep(timeout * 2)
			wg.Done()
		},
	)
	return CloseTestCase{
		Name: name,
		Setup: CloseSetup{
			NodeID:         "node-0",
			PartitionCount: 1,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: CloseParams{
			Timeout: timeout,
		},
		Want: CloseWant{
			Error: expectedErr,
			Mocks: []*mok.Mock{wf.Mock, w0.Mock},
		},
	}
}
