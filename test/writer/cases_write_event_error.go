package writer

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	evs "github.com/kapbit/kapbit-go/event/store"
	repo "github.com/kapbit/repo-go"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	"github.com/ymz-ncnk/mok"
)

func CaseWriteEventWorkerError(t *testing.T) WriteEventTestCase {
	name := "Should propagate worker error"

	var (
		workerErr = fmt.Errorf("worker failed")
		wf        = mocks.NewWorkerFactoryMock()
		w0        = mocks.NewWorkerMock()
	)

	wf.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w0, nil
		},
	)

	reqCh := make(chan wrtr.WriteRequest, 1)
	w0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			defer wg.Done()
			select {
			case <-ctx.Done():
				return
			case req := <-reqCh:
				req.ResultCh <- wrtr.WriteResult{Error: common.MapKafkaError(workerErr)}
			}
		},
	).RegisterRequestCh(
		func() chan<- wrtr.WriteRequest {
			return reqCh
		},
	).RegisterErr(
		func() error {
			return nil
		},
	)

	return WriteEventTestCase{
		Name: name,
		Setup: WriteEventSetup{
			NodeID:         "node-0",
			PartitionCount: 1,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: WriteEventParams{
			Timeout:   time.Second,
			Partition: 0,
			Record:    evs.EventRecord{},
		},
		Want: WriteEventWant{
			Offset: 0,
			Error:  common.MapKafkaError(workerErr),
			Mocks:  []*mok.Mock{wf.Mock, w0.Mock},
		},
	}
}

func CaseWriteEventInvalidPartition(t *testing.T) WriteEventTestCase {
	name := "Should return error for invalid partition"

	var (
		expectedErr = fmt.Errorf("invalid partition 1: client initialized with 1 partitions")
		wf          = mocks.NewWorkerFactoryMock()
		w0          = mocks.NewWorkerMock()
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

	return WriteEventTestCase{
		Name: name,
		Setup: WriteEventSetup{
			NodeID:         "node-0",
			PartitionCount: 1,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: WriteEventParams{
			Timeout:   time.Second,
			Partition: 1, // Invalid
			Record:    evs.EventRecord{},
		},
		Want: WriteEventWant{
			Offset: -1,
			Error:  expectedErr,
			Mocks:  []*mok.Mock{wf.Mock, w0.Mock},
		},
	}
}

func CaseWriteEventContextCanceled(t *testing.T) WriteEventTestCase {
	name := "Should return error if context is already canceled"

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

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	return WriteEventTestCase{
		Name: name,
		Setup: WriteEventSetup{
			NodeID:         "node-0",
			Common:         common.DefaultOptions(),
			PartitionCount: 1,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: WriteEventParams{
			Ctx:       ctx,
			Partition: 0,
			Record:    evs.EventRecord{},
		},
		Want: WriteEventWant{
			Offset: -1,
			Error:  context.Canceled,
			Mocks:  []*mok.Mock{wf.Mock, w0.Mock},
		},
	}
}

func CaseWriteEventWriterClosed(t *testing.T) WriteEventTestCase {
	name := "Should return error if writer is closed"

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

	return WriteEventTestCase{
		Name: name,
		Setup: WriteEventSetup{
			NodeID:         "node-0",
			Common:         common.DefaultOptions(),
			PartitionCount: 1,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: WriteEventParams{
			Timeout:          time.Second,
			Partition:        0,
			Record:           evs.EventRecord{},
			CloseBeforeWrite: true,
		},
		Want: WriteEventWant{
			Offset: -1,
			Error:  repo.ErrClosed,
			Mocks:  []*mok.Mock{wf.Mock, w0.Mock},
		},
	}
}

func CaseWriteEventWorkerNotReady(t *testing.T) WriteEventTestCase {
	name := "Should return error if worker is not ready"

	var (
		wf        = mocks.NewWorkerFactoryMock()
		w0        = mocks.NewWorkerMock()
		workerErr = fmt.Errorf("worker not ready")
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

	return WriteEventTestCase{
		Name: name,
		Setup: WriteEventSetup{
			NodeID:         "node-0",
			Common:         common.DefaultOptions(),
			PartitionCount: 1,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: WriteEventParams{
			Timeout:   time.Second,
			Partition: 0,
			Record:    evs.EventRecord{},
		},
		Want: WriteEventWant{
			Offset: -1,
			Error:  workerErr,
			Mocks:  []*mok.Mock{wf.Mock, w0.Mock},
		},
	}
}

func CaseWriteEventEnqueueContextCanceled(t *testing.T) WriteEventTestCase {
	name := "Should return error if context is canceled while enqueuing"

	var (
		wf = mocks.NewWorkerFactoryMock()
		w0 = mocks.NewWorkerMock()
	)

	wf.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w0, nil
		},
	)

	reqCh := make(chan wrtr.WriteRequest, 1)
	// Fill the channel to trigger blocking in enqueueRequest
	reqCh <- wrtr.WriteRequest{}

	ctx, cancel := context.WithCancel(context.Background())

	w0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			defer wg.Done()
			// Wait a bit then cancel the request context
			time.Sleep(50 * time.Millisecond)
			cancel()
		},
	).RegisterNRequestCh(2,
		func() chan<- wrtr.WriteRequest {
			return reqCh
		},
	).RegisterErr(
		func() error {
			return nil
		},
	)

	return WriteEventTestCase{
		Name: name,
		Setup: WriteEventSetup{
			NodeID:         "node-0",
			Common:         common.DefaultOptions(),
			PartitionCount: 1,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: WriteEventParams{
			Ctx:       ctx,
			Partition: 0,
			Record:    evs.EventRecord{},
		},
		Want: WriteEventWant{
			Offset: -1,
			Error:  context.Canceled,
			Mocks:  []*mok.Mock{wf.Mock, w0.Mock},
		},
	}
}

func CaseWriteEventEnqueueWriterClosed(t *testing.T, writerChan chan *wrtr.Writer) WriteEventTestCase {
	name := "Should return error if writer is closed while enqueuing"

	var (
		wf = mocks.NewWorkerFactoryMock()
		w0 = mocks.NewWorkerMock()
	)

	wf.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w0, nil
		},
	)

	reqCh := make(chan wrtr.WriteRequest, 1)
	// Fill the channel to trigger blocking in enqueueRequest
	reqCh <- wrtr.WriteRequest{}

	w0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			defer wg.Done()
			// Wait for the writer to be available
			writer := <-writerChan
			// Wait a bit then close the writer
			time.Sleep(50 * time.Millisecond)
			_ = writer.Close(ctx)
		},
	).RegisterNRequestCh(2,
		func() chan<- wrtr.WriteRequest {
			return reqCh
		},
	).RegisterErr(
		func() error {
			return nil
		},
	)

	return WriteEventTestCase{
		Name: name,
		Setup: WriteEventSetup{
			NodeID:         "node-0",
			Common:         common.DefaultOptions(),
			PartitionCount: 1,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: WriteEventParams{
			Timeout:   time.Second,
			Partition: 0,
			Record:    evs.EventRecord{},
		},
		Want: WriteEventWant{
			Offset:   -1,
			Error:    repo.ErrClosed,
			Mocks:    []*mok.Mock{wf.Mock, w0.Mock},
			WriterCh: writerChan,
		},
	}
}
