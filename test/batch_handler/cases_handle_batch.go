package batchwriter

import (
	"context"
	"fmt"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	evs "github.com/kapbit/kapbit-go/event/store"
	bhdlr "github.com/kapbit/repo-kafka-go/partition/batch_handler"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

// unknownEvent is an implementation of kafka.Event for testing.
type unknownEvent struct{}

func (e unknownEvent) String() string { return "unknown" }

func HandleBatchSuccess(t *testing.T) HandleBatchTestCase {
	var (
		name              = "Should successfully write events and checkpoints in a batch"
		eventKey          = "wfl-1"
		eventValue        = "event-value"
		eventOffset int64 = 10

		chpt       int64 = 3
		chptOffset int64 = 11

		commonOptions = common.DefaultOptions()

		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterBeginTransaction(
			func() error { return nil },
		).RegisterProduce(
			func(msg *kafka.Message, deliveryChan chan kafka.Event) error {
				wantMsg := &kafka.Message{
					Value: []byte(eventValue),
					Key:   []byte(eventKey),
					TopicPartition: kafka.TopicPartition{
						Topic:     &commonOptions.EventsTopic,
						Partition: 0,
					},
					Opaque: 0,
				}
				asserterror.EqualDeep(t, *msg, *wantMsg)
				return nil
			},
		).RegisterProduce(
			func(msg *kafka.Message, deliveryChan chan kafka.Event) error {
				wantMsg := &kafka.Message{
					Value: common.ChptCodec{}.Marshal(chpt),
					TopicPartition: kafka.TopicPartition{
						Topic:     &commonOptions.CheckpointsTopic,
						Partition: 0,
					},
					Opaque: 1,
				}
				asserterror.EqualDeep(t, *msg, *wantMsg)
				return nil
			},
		).RegisterEvents(
			func() chan kafka.Event {
				ch := make(chan kafka.Event, 2)
				ch <- &kafka.Message{
					TopicPartition: kafka.TopicPartition{
						Offset: kafka.Offset(eventOffset),
					},
					Opaque: 0,
				}
				ch <- &kafka.Message{
					TopicPartition: kafka.TopicPartition{
						Offset: kafka.Offset(chptOffset),
					},
					Opaque: 1,
				}
				return ch
			},
		).RegisterCommitTransaction(
			func(ctx context.Context) error {
				return nil
			},
		).RegisterFlush(
			func(timeoutMs int) int { return 0 },
		).RegisterClose(
			func() {},
		)

		factory = mocks.NewKafkaProducerFactoryMock().RegisterCreate(
			func(txnlID string) (bhdlr.KafkaProducer, error) {
				return producer, nil
			},
		)
	)

	return HandleBatchTestCase{
		Name: name,
		Setup: HandleBatchSetup{
			Ctx:     t.Context(),
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: HandleBatchParams{
			Ctx: t.Context(),
			Batch: []wrtr.WriteRequest{
				{
					Kind: wrtr.OpKindEvent,
					Data: evs.EventRecord{
						Key:     eventKey,
						Payload: []byte(eventValue),
					},
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
				{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     chpt,
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
			},
		},
		Want: HandleBatchWant{
			Error: nil,
			Check: func(t *testing.T, batch []wrtr.WriteRequest) {
				asserterror.EqualDeep(t, <-batch[0].ResultCh, wrtr.WriteResult{Offset: eventOffset})
				asserterror.EqualDeep(t, <-batch[1].ResultCh, wrtr.WriteResult{Offset: chptOffset})
			},
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}

func HandleBatchBeginTxnError(t *testing.T) HandleBatchTestCase {
	var (
		name        = "Should return error if begin txn fails"
		beginTxnErr = fmt.Errorf("begin txn error")

		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterBeginTransaction(
			func() error { return beginTxnErr },
		).RegisterFlush(
			func(timeoutMs int) int { return 0 },
		).RegisterClose(
			func() {},
		)

		factory = mocks.NewKafkaProducerFactoryMock().RegisterCreate(
			func(txnlID string) (bhdlr.KafkaProducer, error) {
				return producer, nil
			},
		)
	)

	return HandleBatchTestCase{
		Name: name,
		Setup: HandleBatchSetup{
			Ctx:     t.Context(),
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: HandleBatchParams{
			Ctx: t.Context(),
			Batch: []wrtr.WriteRequest{
				{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(1),
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
			},
		},
		Want: HandleBatchWant{
			Error: common.MapKafkaError(beginTxnErr),
			Check: func(t *testing.T, batch []wrtr.WriteRequest) {
				asserterror.EqualDeep(t, <-batch[0].ResultCh, wrtr.WriteResult{
					Error: common.MapKafkaError(beginTxnErr),
				})
			},
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}

func HandleBatchCommitTxnError(t *testing.T) HandleBatchTestCase {
	var (
		name      = "Should return error if commit txn fails"
		commitErr = fmt.Errorf("commit txn error")

		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterBeginTransaction(
			func() error { return nil },
		).RegisterProduce(
			func(msg *kafka.Message, deliveryChan chan kafka.Event) error {
				return nil
			},
		).RegisterEvents(
			func() chan kafka.Event {
				ch := make(chan kafka.Event, 1)
				ch <- &kafka.Message{
					TopicPartition: kafka.TopicPartition{Offset: 10},
					Opaque:         0,
				}
				return ch
			},
		).RegisterCommitTransaction(
			func(ctx context.Context) error {
				return commitErr
			},
		).RegisterAbortTransaction(
			func(ctx context.Context) error { return nil },
		).RegisterFlush(
			func(timeoutMs int) int { return 0 },
		).RegisterClose(
			func() {},
		)
		factory = mocks.NewKafkaProducerFactoryMock().RegisterCreate(
			func(txnlID string) (bhdlr.KafkaProducer, error) {
				return producer, nil
			},
		)
	)

	return HandleBatchTestCase{
		Name: name,
		Setup: HandleBatchSetup{
			Ctx:     t.Context(),
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: HandleBatchParams{
			Ctx: t.Context(),
			Batch: []wrtr.WriteRequest{
				{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(10),
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
			},
		},
		Want: HandleBatchWant{
			Error: common.MapKafkaError(commitErr),
			Check: func(t *testing.T, batch []wrtr.WriteRequest) {
				asserterror.EqualDeep(t, <-batch[0].ResultCh, wrtr.WriteResult{
					Error: common.MapKafkaError(commitErr),
				})
			},
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}

func HandleBatchCtxCanceled(t *testing.T) HandleBatchTestCase {
	var (
		name     = "Should return error if context is canceled"
		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterBeginTransaction(
			func() error { return nil },
		).RegisterProduce(
			func(msg *kafka.Message, deliveryChan chan kafka.Event) error {
				return nil
			},
		).RegisterEvents(
			func() chan kafka.Event {
				// Return a channel that will never yield anything,
				// forcing the select to wait until context cancellation.
				return make(chan kafka.Event)
			},
		).RegisterAbortTransaction(
			func(ctx context.Context) error { return nil },
		).RegisterFlush(
			func(timeoutMs int) int { return 0 },
		).RegisterClose(
			func() {},
		)

		factory = mocks.NewKafkaProducerFactoryMock().RegisterCreate(
			func(txnlID string) (bhdlr.KafkaProducer, error) {
				return producer, nil
			},
		)
	)

	ctx, cancel := context.WithCancel(t.Context())
	cancel() // Cancel immediately

	return HandleBatchTestCase{
		Name: name,
		Setup: HandleBatchSetup{
			Ctx:     t.Context(),
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: HandleBatchParams{
			Ctx: ctx,
			Batch: []wrtr.WriteRequest{
				{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(10),
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
			},
		},
		Want: HandleBatchWant{
			Error: context.Canceled,
			Check: func(t *testing.T, batch []wrtr.WriteRequest) {
				asserterror.EqualDeep(t, (<-batch[0].ResultCh).Error, context.Canceled)
			},
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}

func HandleBatchFatalError(t *testing.T) HandleBatchTestCase {
	var (
		name      = "Should return fatal error if fatal error occurs in Events()"
		kFatalErr = kafka.NewError(kafka.ErrInvalidProducerEpoch, "fatal error", true)
		mappedErr = common.MapKafkaError(kFatalErr)

		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterBeginTransaction(
			func() error { return nil },
		).RegisterProduce(
			func(msg *kafka.Message, deliveryChan chan kafka.Event) error {
				return nil
			},
		).RegisterProduce(
			func(msg *kafka.Message, deliveryChan chan kafka.Event) error {
				return nil
			},
		).RegisterEvents(
			func() chan kafka.Event {
				ch := make(chan kafka.Event, 1)
				ch <- kFatalErr
				return ch
			},
		).RegisterAbortTransaction(
			func(ctx context.Context) error { return nil },
		).RegisterFlush(
			func(timeoutMs int) int { return 0 },
		).RegisterClose(
			func() {},
		)

		factory = mocks.NewKafkaProducerFactoryMock().RegisterCreate(
			func(txnlID string) (bhdlr.KafkaProducer, error) {
				return producer, nil
			},
		)
	)

	return HandleBatchTestCase{
		Name: name,
		Setup: HandleBatchSetup{
			Ctx:     t.Context(),
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: HandleBatchParams{
			Ctx: t.Context(),
			Batch: []wrtr.WriteRequest{
				{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(10),
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
				{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(20),
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
			},
		},
		Want: HandleBatchWant{
			Error: mappedErr,
			Check: func(t *testing.T, batch []wrtr.WriteRequest) {
				asserterror.EqualDeep(t, <-batch[0].ResultCh, wrtr.WriteResult{
					Error: mappedErr,
				})
				asserterror.EqualDeep(t, <-batch[1].ResultCh, wrtr.WriteResult{
					Error: mappedErr,
				})
			},
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}

func HandleBatchFencing(t *testing.T) HandleBatchTestCase {
	var (
		name     = "Should return fencing error if producer is fenced"
		fenceErr = kafka.NewError(kafka.ErrProducerFenced, "producer fenced", true)

		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterBeginTransaction(
			func() error { return nil },
		).RegisterProduce(
			func(msg *kafka.Message, deliveryChan chan kafka.Event) error {
				return nil
			},
		).RegisterEvents(
			func() chan kafka.Event {
				ch := make(chan kafka.Event, 1)
				ch <- &kafka.Message{
					TopicPartition: kafka.TopicPartition{Error: fenceErr},
					Opaque:         0,
				}
				return ch
			},
		).RegisterAbortTransaction(
			func(ctx context.Context) error { return nil },
		).RegisterFlush(
			func(timeoutMs int) int { return 0 },
		).RegisterClose(
			func() {},
		)
	)
	return HandleBatchTestCase{
		Name: name,
		Setup: HandleBatchSetup{
			Ctx:    t.Context(),
			NodeID: "node-0",
			Common: common.DefaultOptions(),
			Factory: mocks.NewKafkaProducerFactoryMock().RegisterCreate(
				func(txnID string) (bhdlr.KafkaProducer, error) {
					return producer, nil
				},
			),
		},
		Params: HandleBatchParams{
			Ctx: t.Context(),
			Batch: []wrtr.WriteRequest{
				{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(10),
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
			},
		},
		Want: HandleBatchWant{
			Error: common.MapKafkaError(fenceErr),
			Check: func(t *testing.T, batch []wrtr.WriteRequest) {
				asserterror.EqualDeep(t, <-batch[0].ResultCh, wrtr.WriteResult{
					Error: common.MapKafkaError(fenceErr),
				})
			},
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}

func HandleBatchNonFatalError(t *testing.T) HandleBatchTestCase {
	var (
		name               = "Should ignore non-fatal errors in Events()"
		kNonFatalErr       = kafka.NewError(kafka.ErrAllBrokersDown, "non-fatal error", false)
		eventOffset  int64 = 100

		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterBeginTransaction(
			func() error { return nil },
		).RegisterProduce(
			func(msg *kafka.Message, deliveryChan chan kafka.Event) error {
				return nil
			},
		).RegisterEvents(
			func() chan kafka.Event {
				ch := make(chan kafka.Event, 2)
				// First send a non-fatal error
				ch <- kNonFatalErr
				// Then send a successful message
				ch <- &kafka.Message{
					TopicPartition: kafka.TopicPartition{Offset: kafka.Offset(eventOffset)},
					Opaque:         0,
				}
				return ch
			},
		).RegisterCommitTransaction(
			func(ctx context.Context) error {
				return nil
			},
		).RegisterFlush(
			func(timeoutMs int) int { return 0 },
		).RegisterClose(
			func() {},
		)

		factory = mocks.NewKafkaProducerFactoryMock().RegisterCreate(
			func(txnlID string) (bhdlr.KafkaProducer, error) {
				return producer, nil
			},
		)
	)

	return HandleBatchTestCase{
		Name: name,
		Setup: HandleBatchSetup{
			Ctx:     t.Context(),
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: HandleBatchParams{
			Ctx: t.Context(),
			Batch: []wrtr.WriteRequest{
				{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(10),
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
			},
		},
		Want: HandleBatchWant{
			Error: nil,
			Check: func(t *testing.T, batch []wrtr.WriteRequest) {
				asserterror.EqualDeep(t, <-batch[0].ResultCh, wrtr.WriteResult{
					Offset: eventOffset,
				})
			},
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}

func HandleBatchProduceError(t *testing.T) HandleBatchTestCase {
	var (
		name       = "Should return error if produce fails"
		produceErr = fmt.Errorf("produce error")

		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterBeginTransaction(
			func() error { return nil },
		).RegisterProduce(
			func(msg *kafka.Message, deliveryChan chan kafka.Event) error {
				return produceErr
			},
		).RegisterAbortTransaction(
			func(ctx context.Context) error { return nil },
		).RegisterFlush(
			func(timeoutMs int) int { return 0 },
		).RegisterClose(
			func() {},
		)

		factory = mocks.NewKafkaProducerFactoryMock().RegisterCreate(
			func(txnlID string) (bhdlr.KafkaProducer, error) {
				return producer, nil
			},
		)
	)

	return HandleBatchTestCase{
		Name: name,
		Setup: HandleBatchSetup{
			Ctx:     t.Context(),
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: HandleBatchParams{
			Ctx: t.Context(),
			Batch: []wrtr.WriteRequest{
				{
					Kind: wrtr.OpKindEvent,
					Data: evs.EventRecord{
						Key:     "k1",
						Payload: []byte("v1"),
					},
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
			},
		},
		Want: HandleBatchWant{
			Error: common.MapKafkaError(produceErr),
			Check: func(t *testing.T, batch []wrtr.WriteRequest) {
				asserterror.EqualDeep(t, <-batch[0].ResultCh, wrtr.WriteResult{Error: common.MapKafkaError(produceErr)})
			},
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}

func HandleBatchResultError(t *testing.T) HandleBatchTestCase {
	var (
		name   = "Should return error if a message in batch fails"
		resErr = fmt.Errorf("result error")

		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterBeginTransaction(
			func() error { return nil },
		)
	)

	// Produce 2 messages
	for range 2 {
		producer.RegisterProduce(
			func(msg *kafka.Message, deliveryChan chan kafka.Event) error {
				return nil
			},
		)
	}

	producer.RegisterEvents(
		func() chan kafka.Event {
			ch := make(chan kafka.Event, 1)
			ch <- &kafka.Message{
				TopicPartition: kafka.TopicPartition{Error: resErr},
				Opaque:         0,
			}
			return ch
		},
	)

	producer.RegisterAbortTransaction(
		func(ctx context.Context) error { return nil },
	).RegisterFlush(
		func(timeoutMs int) int { return 0 },
	).RegisterClose(
		func() {},
	)

	factory := mocks.NewKafkaProducerFactoryMock().RegisterCreate(
		func(txnlID string) (bhdlr.KafkaProducer, error) {
			return producer, nil
		},
	)

	return HandleBatchTestCase{
		Name: name,
		Setup: HandleBatchSetup{
			Ctx:     t.Context(),
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: HandleBatchParams{
			Ctx: t.Context(),
			Batch: []wrtr.WriteRequest{
				{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(10),
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
				{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(11),
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
			},
		},
		Want: HandleBatchWant{
			Error: common.MapKafkaError(resErr),
			Check: func(t *testing.T, batch []wrtr.WriteRequest) {
				asserterror.EqualDeep(t, <-batch[0].ResultCh, wrtr.WriteResult{
					Error: common.MapKafkaError(resErr),
				})
				asserterror.EqualDeep(t, <-batch[1].ResultCh, wrtr.WriteResult{
					Error: bhdlr.ErrTransactionFailed,
				})
			},
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}

func HandleBatchStaleEvent(t *testing.T) HandleBatchTestCase {
	var (
		name     = "Should ignore stale events in result collection"
		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterBeginTransaction(
			func() error { return nil },
		).RegisterProduce(
			func(msg *kafka.Message, deliveryChan chan kafka.Event) error {
				return nil
			},
		).RegisterEvents(
			func() chan kafka.Event {
				ch := make(chan kafka.Event, 2)
				// Stale event (wrong Opaque)
				ch <- &kafka.Message{
					TopicPartition: kafka.TopicPartition{Offset: 100},
					Opaque:         -1,
				}
				// Correct event
				ch <- &kafka.Message{
					TopicPartition: kafka.TopicPartition{Offset: 101},
					Opaque:         0,
				}
				return ch
			},
		).RegisterCommitTransaction(
			func(ctx context.Context) error { return nil },
		).RegisterFlush(
			func(timeoutMs int) int { return 0 },
		).RegisterClose(
			func() {},
		)

		factory = mocks.NewKafkaProducerFactoryMock().RegisterCreate(
			func(txnlID string) (bhdlr.KafkaProducer, error) {
				return producer, nil
			},
		)
	)

	return HandleBatchTestCase{
		Name: name,
		Setup: HandleBatchSetup{
			Ctx:     t.Context(),
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: HandleBatchParams{
			Ctx: t.Context(),
			Batch: []wrtr.WriteRequest{
				{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(10),
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
			},
		},
		Want: HandleBatchWant{
			Error: nil,
			Check: func(t *testing.T, batch []wrtr.WriteRequest) {
				// Only the correct event result should be received
				asserterror.EqualDeep(t, <-batch[0].ResultCh, wrtr.WriteResult{
					Offset: 101,
				})
			},
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}

func HandleBatchUnknownEvent(t *testing.T) HandleBatchTestCase {
	var (
		name     = "Should ignore unknown event types in result collection"
		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterBeginTransaction(
			func() error { return nil },
		).RegisterProduce(
			func(msg *kafka.Message, deliveryChan chan kafka.Event) error {
				return nil
			},
		).RegisterEvents(
			func() chan kafka.Event {
				ch := make(chan kafka.Event, 2)
				// Totally unknown event type
				ch <- unknownEvent{}
				// Correct event
				ch <- &kafka.Message{
					TopicPartition: kafka.TopicPartition{Offset: 201},
					Opaque:         0,
				}
				return ch
			},
		).RegisterCommitTransaction(
			func(ctx context.Context) error { return nil },
		).RegisterFlush(
			func(timeoutMs int) int { return 0 },
		).RegisterClose(
			func() {},
		)

		factory = mocks.NewKafkaProducerFactoryMock().RegisterCreate(
			func(txnlID string) (bhdlr.KafkaProducer, error) {
				return producer, nil
			},
		)
	)

	return HandleBatchTestCase{
		Name: name,
		Setup: HandleBatchSetup{
			Ctx:     t.Context(),
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: HandleBatchParams{
			Ctx: t.Context(),
			Batch: []wrtr.WriteRequest{
				{
					Kind:     wrtr.OpKindCheckpoint,
					Data:     int64(10),
					ResultCh: make(chan wrtr.WriteResult, 1),
				},
			},
		},
		Want: HandleBatchWant{
			Error: nil,
			Check: func(t *testing.T, batch []wrtr.WriteRequest) {
				// Only the correct event result should be received
				asserterror.EqualDeep(t, <-batch[0].ResultCh, wrtr.WriteResult{
					Offset: 201,
				})
			},
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}
