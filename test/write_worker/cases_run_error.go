package writeworker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wwrk "github.com/kapbit/repo-kafka-go/partition/write_worker"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

func CaseRunBatchError(t *testing.T) RunTestCase {
	name := "Should recreate batch writer if HandleBatch fails"

	var (
		ctx, cancel = context.WithCancel(t.Context())
		batchErr    = fmt.Errorf("batch error")
		bw1         = mocks.NewBatchWriterMock()
		bw2         = mocks.NewBatchWriterMock()
		factory     = mocks.NewBatchHandlerFactoryMock()
	)

	// 1. Initial creation
	factory.RegisterCreate(
		func(nodeID string, partition int) (wwrk.BatchHandler, error) {
			return bw1, nil
		},
	)

	// 2. Batch fails on first writer
	bw1.RegisterHandleBatch(
		func(ctx context.Context, batch []wrtr.WriteRequest) error {
			for _, req := range batch {
				req.ResultCh <- wrtr.WriteResult{Error: batchErr}
			}
			return batchErr
		},
	)
	bw1.RegisterClose(
		func(ctx context.Context) error {
			return nil
		},
	)

	// 3. Recreation after error
	factory.RegisterCreate(
		func(nodeID string, partition int) (wwrk.BatchHandler, error) {
			return bw2, nil
		},
	)

	// 4. Success on second writer
	bw2.RegisterHandleBatch(func(ctx context.Context, batch []wrtr.WriteRequest) error {
		for _, req := range batch {
			req.ResultCh <- wrtr.WriteResult{Offset: 222}
		}
		cancel()
		return nil
	})
	bw2.RegisterClose(func(ctx context.Context) error {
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
				wwrk.WithBatchLinger(0),
				wwrk.WithBatchSize(1),
				wwrk.WithRequestChannelSize(10),
			},
		},
		Params: RunParams{
			Ctx: ctx,
			Interaction: func(w *wwrk.WriteWorker) {
				// Send first request (fails)
				req1 := wrtr.WriteRequest{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(111),
					ResultCh: make(chan wrtr.WriteResult, 1),
				}
				w.RequestCh() <- req1
				res1 := <-req1.ResultCh
				asserterror.EqualError(t, res1.Error, batchErr)

				time.Sleep(10 * time.Millisecond)

				// Send second request (succeeds)
				req2 := wrtr.WriteRequest{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(222),
					ResultCh: make(chan wrtr.WriteResult, 1),
				}
				w.RequestCh() <- req2
				res2 := <-req2.ResultCh
				asserterror.EqualDeep(t, res2, wrtr.WriteResult{Offset: 222})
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

func CaseRunConfigError(t *testing.T) RunTestCase {
	name := "Should stop if config error occurs during handler creation"

	var (
		factory   = mocks.NewBatchHandlerFactoryMock()
		configErr = kafka.NewError(kafka.ErrInvalidConfig, "invalid config", false)
	)

	factory.RegisterCreate(
		func(nodeID string, partition int) (wwrk.BatchHandler, error) {
			return nil, configErr
		},
	)

	return RunTestCase{
		Name: name,
		Setup: RunSetup{
			NodeID:    "node-0",
			Partition: 0,
			Common:    common.DefaultOptions(),
			Factory:   factory,
			Opts:      []wwrk.SetOption{wwrk.WithLogger(test.NopLogger)},
		},
		Params: RunParams{
			Ctx: context.Background(),
		},
		Want: RunWant{
			Check: func(t *testing.T, w *wwrk.WriteWorker) {
				asserterror.EqualDeep(t, w.Err(), common.MapKafkaError(configErr))
			},
			Mocks: []*mok.Mock{factory.Mock},
		},
	}
}

func CaseRunConfigErrorStrings(t *testing.T) RunTestCase {
	name := "Should stop if config error string matches"

	var (
		factory = mocks.NewBatchHandlerFactoryMock()
		// Test one of the string contains cases
		configErr = fmt.Errorf("No such configuration property: \"foo\"")
	)

	factory.RegisterCreate(
		func(nodeID string, partition int) (wwrk.BatchHandler, error) {
			return nil, configErr
		},
	)

	return RunTestCase{
		Name: name,
		Setup: RunSetup{
			NodeID:    "node-0",
			Partition: 0,
			Common:    common.DefaultOptions(),
			Factory:   factory,
			Opts:      []wwrk.SetOption{wwrk.WithLogger(test.NopLogger)},
		},
		Params: RunParams{
			Ctx: context.Background(),
		},
		Want: RunWant{
			Check: func(t *testing.T, w *wwrk.WriteWorker) {
				asserterror.EqualDeep(t, w.Err(), common.MapKafkaError(configErr))
			},
			Mocks: []*mok.Mock{factory.Mock},
		},
	}
}

func CaseRunFencedError(t *testing.T) RunTestCase {
	name := "Should stop if fenced error occurs during handler creation"

	var (
		factory   = mocks.NewBatchHandlerFactoryMock()
		fencedErr = kafka.NewError(kafka.ErrFenced, "fenced", false)
	)

	factory.RegisterCreate(
		func(nodeID string, partition int) (wwrk.BatchHandler, error) {
			return nil, fencedErr
		},
	)

	return RunTestCase{
		Name: name,
		Setup: RunSetup{
			NodeID:    "node-0",
			Partition: 0,
			Common:    common.DefaultOptions(),
			Factory:   factory,
			Opts:      []wwrk.SetOption{wwrk.WithLogger(test.NopLogger)},
		},
		Params: RunParams{
			Ctx: context.Background(),
		},
		Want: RunWant{
			Check: func(t *testing.T, w *wwrk.WriteWorker) {
				asserterror.EqualDeep(t, w.Err(), common.MapKafkaError(fencedErr))
			},
			Mocks: []*mok.Mock{factory.Mock},
		},
	}
}

func CaseRunHandlerCloseError(t *testing.T) RunTestCase {
	name := "Should stop worker even if batch handler close fails"

	var (
		handler  = mocks.NewBatchWriterMock()
		factory  = mocks.NewBatchHandlerFactoryMock()
		closeErr = fmt.Errorf("close error")
	)

	factory.RegisterCreate(
		func(nodeID string, partition int) (wwrk.BatchHandler, error) {
			return handler, nil
		},
	)

	handler.RegisterClose(
		func(ctx context.Context) error {
			return closeErr
		},
	)

	ctx, cancel := context.WithCancel(context.Background())
	interaction := func(w *wwrk.WriteWorker) {
		go func() {
			// Wait for worker to enter Run and call makeHandler
			time.Sleep(10 * time.Millisecond)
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
			Opts:      []wwrk.SetOption{wwrk.WithLogger(test.NopLogger)},
		},
		Params: RunParams{
			Ctx:         ctx,
			Interaction: interaction,
		},
		Want: RunWant{
			Check: func(t *testing.T, w *wwrk.WriteWorker) {
				asserterror.EqualError(t, w.Err(), context.Canceled)
			},
			Mocks: []*mok.Mock{handler.Mock, factory.Mock},
		},
	}
}

func CaseRunMakeWriterError(t *testing.T) RunTestCase {
	name := "Should stop worker if initial batch writer creation fails with fatal error"

	var (
		makeErr = fmt.Errorf("fatal config error: Invalid value") // configError returns true for this
		factory = mocks.NewBatchHandlerFactoryMock()
	)

	factory.RegisterCreate(
		func(nodeID string, partition int) (wwrk.BatchHandler, error) {
			return nil, makeErr
		},
	)

	return RunTestCase{
		Name: name,
		Setup: RunSetup{
			NodeID:  "node-0",
			Factory: factory,
			Opts: []wwrk.SetOption{
				wwrk.WithLogger(test.NopLogger),
				wwrk.WithRequestChannelSize(10),
			},
		},
		Params: RunParams{
			Ctx: t.Context(),
		},
		Want: RunWant{
			Check: func(t *testing.T, w *wwrk.WriteWorker) {
				asserterror.EqualDeep(t, w.Err(), common.MapKafkaError(makeErr))
			},
			Mocks: []*mok.Mock{factory.Mock},
		},
	}
}
