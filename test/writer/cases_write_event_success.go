package writer

import (
	"context"
	"sync"
	"testing"
	"time"

	evs "github.com/kapbit/kapbit-go/event/store"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

func CaseWriteEventSuccess(t *testing.T) WriteEventTestCase {
	name := "Should successfully write event"

	var (
		expectedOffset = int64(100)
		expectedRecord = evs.EventRecord{Key: "wfl-1"}
		workerFactory  = mocks.NewWorkerFactoryMock()
		worker0        = mocks.NewWorkerMock()
		worker1        = mocks.NewWorkerMock()
	)

	workerFactory.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			asserterror.Equal(t, partition, 0)
			return worker0, nil
		},
	).RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			asserterror.Equal(t, partition, 1)
			return worker1, nil
		},
	)

	reqCh := make(chan wrtr.WriteRequest, 1)
	worker0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			wg.Done()
		},
	)
	worker1.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			defer wg.Done()
			select {
			case <-ctx.Done():
				return
			case req := <-reqCh:
				asserterror.Equal(t, req.Kind, wrtr.OpKindEvent)
				asserterror.EqualDeep(t, req.Data, expectedRecord)
				req.ResultCh <- wrtr.WriteResult{Offset: expectedOffset}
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
			Common:         common.DefaultOptions(),
			PartitionCount: 2,
			WorkerFactory:  workerFactory,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: WriteEventParams{
			Timeout:   time.Second,
			Partition: 1,
			Record:    expectedRecord,
		},
		Want: WriteEventWant{
			Offset: expectedOffset,
			Error:  nil,
			Mocks:  []*mok.Mock{workerFactory.Mock, worker0.Mock, worker1.Mock},
		},
	}
}

func CaseWriteEventBackpressure(t *testing.T) WriteEventTestCase {
	name := "Should handle backpressure and eventually write event"

	var (
		expectedOffset = int64(300)
		wf             = mocks.NewWorkerFactoryMock()
		w0             = mocks.NewWorkerMock()
	)

	wf.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w0, nil
		},
	)

	// Create a buffered channel of size 1 and fill it to cause backpressure
	reqCh := make(chan wrtr.WriteRequest, 1)
	dummyReq := wrtr.WriteRequest{
		ResultCh: make(chan wrtr.WriteResult, 1),
	}
	reqCh <- dummyReq

	w0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			defer wg.Done()

			// Simulate blockage
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
				// Drain the dummy request to clear blockage
				<-reqCh
			}

			// Now handle the actual request from WriteEvent
			select {
			case <-ctx.Done():
				return
			case req := <-reqCh:
				req.ResultCh <- wrtr.WriteResult{Offset: expectedOffset}
			}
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
			Offset: expectedOffset,
			Error:  nil,
			Mocks:  []*mok.Mock{wf.Mock, w0.Mock},
		},
	}
}

func CaseWriteEventEnqueueSuccess(t *testing.T) WriteEventTestCase {
	name := "Should successfully enqueue after blocking"

	var (
		expectedOffset = int64(400)
		wf             = mocks.NewWorkerFactoryMock()
		w0             = mocks.NewWorkerMock()
	)

	wf.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w0, nil
		},
	)

	reqCh := make(chan wrtr.WriteRequest, 1)
	// Fill the channel to trigger blocking in enqueueRequest
	dummyReq := wrtr.WriteRequest{
		ResultCh: make(chan wrtr.WriteResult, 1),
	}
	reqCh <- dummyReq

	w0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			defer wg.Done()

			// Drain one request to allow the next one to be enqueued
			time.Sleep(50 * time.Millisecond)
			<-reqCh

			// Now handle the actual request
			select {
			case <-ctx.Done():
				return
			case req := <-reqCh:
				req.ResultCh <- wrtr.WriteResult{Offset: expectedOffset}
			}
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
			Offset: expectedOffset,
			Error:  nil,
			Mocks:  []*mok.Mock{wf.Mock, w0.Mock},
		},
	}
}
