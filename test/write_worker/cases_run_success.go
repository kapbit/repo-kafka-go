package writeworker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/kapbit/repo-kafka-go/partition/common"
	wwrk "github.com/kapbit/repo-kafka-go/partition/write_worker"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

func CaseRunSuccess(t *testing.T) RunTestCase {
	name := "Should successfully run worker and process batch"

	var (
		ctx, cancel = context.WithCancel(t.Context())
		batchWriter = mocks.NewBatchWriterMock()
		factory     = mocks.NewBatchHandlerFactoryMock()
	)

	factory.RegisterCreate(
		func(nodeID string, partition int) (wwrk.BatchHandler, error) {
			return batchWriter, nil
		},
	)

	batchWriter.RegisterHandleBatch(
		func(ctx context.Context, batch []wrtr.WriteRequest) error {
			if len(batch) != 3 {
				panic(fmt.Sprintf("expected batch size 3, got %d", len(batch)))
			}
			for _, req := range batch {
				req.ResultCh <- wrtr.WriteResult{Offset: 100}
			}
			cancel() // Stop the worker after one batch
			return nil
		},
	)

	batchWriter.RegisterClose(func(ctx context.Context) error {
		return nil
	})

	return RunTestCase{
		Name: name,
		Setup: RunSetup{
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []wwrk.SetOption{
				wwrk.WithLogger(test.NopLogger),
				wwrk.WithBatchLinger(10 * time.Millisecond),
				wwrk.WithBatchSize(3),
				wwrk.WithRequestChannelSize(10),
			},
		},
		Params: RunParams{
			Ctx: ctx,
			Interaction: func(w *wwrk.WriteWorker) {
				reqs := make([]wrtr.WriteRequest, 3)
				for i := range 3 {
					reqs[i] = wrtr.WriteRequest{
						Kind:     wrtr.OpKindCheckpoint,
						Data:     int64(123),
						ResultCh: make(chan wrtr.WriteResult, 1),
					}
					w.RequestCh() <- reqs[i]
				}
				for i := range 3 {
					res := <-reqs[i].ResultCh
					asserterror.EqualDeep(t, res, wrtr.WriteResult{Offset: 100})
				}
			},
		},
		Want: RunWant{
			Check: func(t *testing.T, w *wwrk.WriteWorker) {
				if err := w.Err(); err != nil && err != context.Canceled {
					t.Errorf("expected nil or context.Canceled error, got %v", err)
				}
			},
			Mocks: []*mok.Mock{factory.Mock, batchWriter.Mock},
		},
	}
}

func CaseRunRecovery(t *testing.T) RunTestCase {
	name := "Should successfully recover after repeated errors"

	var (
		factory   = mocks.NewBatchHandlerFactoryMock()
		handler   = mocks.NewBatchWriterMock()
		err       = fmt.Errorf("repeated error")
		callCount = 0
	)

	// 1. Initial makeHandler -> 2 errors + 1 success = 3 calls
	// 2. First batch error recreateHandler -> 1 success = 1 call
	// 3. Second batch error recreateHandler -> 1 success = 1 call
	// Total = 5 calls
	factory.RegisterNCreate(5,
		func(nodeID string, partition int) (wwrk.BatchHandler, error) {
			callCount++
			if callCount <= 2 {
				return nil, err
			}
			return handler, nil
		},
	)

	// Two batches processed with error
	handler.RegisterNHandleBatch(2,
		func(ctx context.Context, batch []wrtr.WriteRequest) error {
			return err
		},
	)

	// Close calls:
	// 1. First recreateHandler
	// 2. Second recreateHandler
	// 3. Final shutdown cleanup
	// Total = 3 calls
	handler.RegisterNClose(3,
		func(ctx context.Context) error {
			return nil
		},
	)

	ctx, cancel := context.WithCancel(context.Background())

	interaction := func(w *wwrk.WriteWorker) {
		go func() {
			// Wait until worker is ready (initial makeHandler done)
			for w.Err() != nil {
				time.Sleep(10 * time.Millisecond)
			}

			// Send two requests to trigger two batches and two recreations
			resCh := make(chan wrtr.WriteResult, 1)
			w.RequestCh() <- wrtr.WriteRequest{ResultCh: resCh}

			// Wait for first recreation to complete
			time.Sleep(50 * time.Millisecond)

			w.RequestCh() <- wrtr.WriteRequest{ResultCh: resCh}

			// Wait for second recreation
			time.Sleep(50 * time.Millisecond)
			cancel()
		}()
	}

	return RunTestCase{
		Name: name,
		Setup: RunSetup{
			NodeID:    "node-0",
			Partition: 0,
			Common:    common.DefaultOptions(),
			Factory:   factory,
			Opts: []wwrk.SetOption{
				wwrk.WithLogger(test.NopLogger),
				wwrk.WithKafkaProducerRetryInitialInterval(1 * time.Millisecond),
				wwrk.WithBatchLinger(1 * time.Millisecond),
			},
		},
		Params: RunParams{
			Ctx:         ctx,
			Interaction: interaction,
		},
		Want: RunWant{
			Check: func(t *testing.T, w *wwrk.WriteWorker) {
				asserterror.EqualError(t, w.Err(), context.Canceled)
			},
			Mocks: []*mok.Mock{factory.Mock, handler.Mock},
		},
	}
}

func CaseRunRecreationDrain(t *testing.T) RunTestCase {
	name := "Should drain and fail requests while recreating batch writer"

	var (
		ctx, cancel = context.WithCancel(t.Context())
		initialErr  = fmt.Errorf("initial produce fail")
		factoryErr  = fmt.Errorf("factory fail")
		bw1         = mocks.NewBatchWriterMock()
		bw2         = mocks.NewBatchWriterMock()
		factory     = mocks.NewBatchHandlerFactoryMock()
	)

	// 1. Initial creation (success)
	factory.RegisterCreate(
		func(nodeID string, partition int) (wwrk.BatchHandler, error) {
			return bw1, nil
		},
	)

	// 2. Initial batch (fails) -> triggers recreateBatchWriter
	bw1.RegisterHandleBatch(
		func(ctx context.Context, batch []wrtr.WriteRequest) error {
			for _, req := range batch {
				req.ResultCh <- wrtr.WriteResult{Error: initialErr}
			}
			return initialErr
		},
	)
	bw1.RegisterClose(
		func(ctx context.Context) error {
			return nil
		},
	)

	// 3. Recreation attempt (fails) -> triggers backoff retry loop (waitLoop)
	factory.RegisterCreate(
		func(nodeID string, partition int) (wwrk.BatchHandler, error) {
			return nil, factoryErr
		},
	)

	// 4. Second recreation attempt (success) -> completes retry loop
	factory.RegisterCreate(
		func(nodeID string, partition int) (wwrk.BatchHandler, error) {
			return bw2, nil
		},
	)

	// bw2 should be closed when worker stops
	bw2.RegisterHandleBatch(
		func(ctx context.Context, batch []wrtr.WriteRequest) error {
			for _, req := range batch {
				req.ResultCh <- wrtr.WriteResult{Offset: 200}
			}
			cancel()
			return nil
		},
	)
	bw2.RegisterClose(
		func(ctx context.Context) error {
			return nil
		},
	)

	return RunTestCase{
		Name: name,
		Setup: RunSetup{
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []wwrk.SetOption{
				wwrk.WithLogger(test.NopLogger),
				wwrk.WithBatchLinger(0),
				wwrk.WithBatchSize(1),
				wwrk.WithRequestChannelSize(10),
				wwrk.WithKafkaProducerRetryInitialInterval(100 * time.Millisecond),
				wwrk.WithKafkaProducerRetryMaxInterval(100 * time.Millisecond),
			},
		},
		Params: RunParams{
			Ctx: ctx,
			Interaction: func(w *wwrk.WriteWorker) {
				defer cancel()
				// a. Trigger the initial failure
				req1 := wrtr.WriteRequest{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(1),
					ResultCh: make(chan wrtr.WriteResult, 1),
				}
				w.RequestCh() <- req1
				<-req1.ResultCh

				// Wait a bit to ensure worker is in the waitLoop (backoff)
				time.Sleep(20 * time.Millisecond)

				// b. Send a request during the backoff - it should be failed immediately
				req2 := wrtr.WriteRequest{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(2),
					ResultCh: make(chan wrtr.WriteResult, 1),
				}
				w.RequestCh() <- req2

				res2 := <-req2.ResultCh
				wantErrMsg := wwrk.NewStorageDisconnectedError(
					common.MapKafkaError(factoryErr),
				).Error()
				if res2.Error == nil || res2.Error.Error() != wantErrMsg {
					t.Errorf("expected error %q, got %v", wantErrMsg, res2.Error)
					return
				}

				// Wait for backoff to end and bw2 to be created.
				time.Sleep(200 * time.Millisecond)

				// req3 should now succeed
				req3 := wrtr.WriteRequest{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(3),
					ResultCh: make(chan wrtr.WriteResult, 1),
				}
				w.RequestCh() <- req3
				res3 := <-req3.ResultCh
				asserterror.EqualDeep(t, res3, wrtr.WriteResult{Offset: 200})
			},
		},
		Want: RunWant{
			Check: func(t *testing.T, w *wwrk.WriteWorker) {
				asserterror.EqualError(t, w.Err(), context.Canceled)
			},
			Mocks: []*mok.Mock{factory.Mock, bw1.Mock, bw2.Mock},
		},
	}
}
