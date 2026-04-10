package writer

import (
	"context"
	"fmt"
	"sync"

	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	"github.com/ymz-ncnk/mok"
)

func CaseReadySuccess() ReadyTestCase {
	name := "Should return true if worker is ready"

	var (
		wf = mocks.NewWorkerFactoryMock()
		w0 = mocks.NewWorkerMock()
	)

	wf.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w0, nil
		},
	)
	w0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			wg.Done()
		},
	).RegisterErr(
		func() error {
			return nil
		},
	)

	return ReadyTestCase{
		Name: name,
		Setup: ReadySetup{
			NodeID:         "node-0",
			Common:         common.DefaultOptions(),
			PartitionCount: 1,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: ReadyParams{
			Partition: 0,
		},
		Want: ReadyWant{
			Ready: true,
			Mocks: []*mok.Mock{wf.Mock, w0.Mock},
		},
	}
}

func CaseReadyWorkerError() ReadyTestCase {
	name := "Should return false if worker has error"
	var (
		wf        = mocks.NewWorkerFactoryMock()
		w0        = mocks.NewWorkerMock()
		workerErr = fmt.Errorf("worker error")
	)

	wf.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w0, nil
		},
	)
	w0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			wg.Done()
		},
	).RegisterErr(
		func() error {
			return workerErr
		},
	)

	return ReadyTestCase{
		Name: name,
		Setup: ReadySetup{
			NodeID:         "node-0",
			Common:         common.DefaultOptions(),
			PartitionCount: 1,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: ReadyParams{
			Partition: 0,
		},
		Want: ReadyWant{
			Ready: false,
			Mocks: []*mok.Mock{wf.Mock, w0.Mock},
		},
	}
}

func CaseReadyInvalidPartition() ReadyTestCase {
	name := "Should return false for invalid partition"
	var (
		wf = mocks.NewWorkerFactoryMock()
		w0 = mocks.NewWorkerMock()
	)

	wf.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w0, nil
		},
	)
	w0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			wg.Done()
		},
	)

	return ReadyTestCase{
		Name: name,
		Setup: ReadySetup{
			NodeID:         "node-0",
			Common:         common.DefaultOptions(),
			PartitionCount: 1,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: ReadyParams{
			Partition: 1, // Invalid
		},
		Want: ReadyWant{
			Ready: false,
			Mocks: []*mok.Mock{wf.Mock, w0.Mock},
		},
	}
}
