package batchwriter

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	bhdlr "github.com/kapbit/repo-kafka-go/partition/batch_handler"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	"github.com/ymz-ncnk/mok"
)

func CaseCloseSuccess(t *testing.T) CloseTestCase {
	var (
		name    = "Should successfully close batch writer"
		timeout = 500 * time.Millisecond

		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterFlush(
			func(timeoutMs int) int {
				expectedMs := int(timeout.Milliseconds())
				if timeoutMs < expectedMs-50 || timeoutMs > expectedMs+50 {
					t.Errorf("unexpected flush timeout: got %v, want near %v", timeoutMs, expectedMs)
				}
				return 0
			},
		).RegisterClose(
			func() {},
		)

		factory = mocks.NewKafkaProducerFactoryMock().RegisterCreate(
			func(txnlID string) (bhdlr.KafkaProducer, error) {
				return producer, nil
			},
		)
	)
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()

	return CloseTestCase{
		Name: name,
		Setup: CloseSetup{
			Ctx:       t.Context(),
			NodeID:    "node-0",
			Common:    common.DefaultOptions(),
			Partition: 0,
			TxnlID:    "tx-1",
			Factory:   factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: CloseParams{
			Ctx: ctx,
		},
		Want: CloseWant{
			Error: nil,
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}

func CaseCloseWithActiveTxn(t *testing.T) CloseTestCase {
	var (
		name     = "Should abort active transaction on close"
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
				// Block indefinitely until context is canceled or handler closed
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

	return CloseTestCase{
		Name: name,
		Setup: CloseSetup{
			Ctx:       t.Context(),
			NodeID:    "node-0",
			Common:    common.DefaultOptions(),
			Partition: 0,
			TxnlID:    "tx-1",
			Factory:   factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: CloseParams{
			Ctx: t.Context(),
		},
		Action: func(t *testing.T, handler *bhdlr.BatchHandler) {
			// Start a transaction in a goroutine
			go func() {
				batch := []wrtr.WriteRequest{
					{
						Kind:     wrtr.OpKindCheckpoint,
						Data:     int64(10),
						ResultCh: make(chan wrtr.WriteResult, 1),
					},
				}
				// This will block in collectResults because Events() is an empty channel
				_ = handler.HandleBatch(t.Context(), batch)
			}()
			// Give it a tiny bit of time to reach BeginTransaction and Produce
			time.Sleep(10 * time.Millisecond)
		},
		Want: CloseWant{
			Error: nil,
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}

func CaseCloseWithFlushError(t *testing.T) CloseTestCase {
	var (
		name           = "Should return error if flush fails during close"
		unflushedCount = 5
		wantError      = fmt.Errorf("closed with %d messages still in queue", unflushedCount)

		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error { return nil },
		).RegisterFlush(
			func(timeoutMs int) int {
				return unflushedCount
			},
		).RegisterClose(
			func() {},
		)

		factory = mocks.NewKafkaProducerFactoryMock().RegisterCreate(
			func(txnlID string) (bhdlr.KafkaProducer, error) {
				return producer, nil
			},
		)
	)

	return CloseTestCase{
		Name: name,
		Setup: CloseSetup{
			Ctx:       t.Context(),
			NodeID:    "node-0",
			Common:    common.DefaultOptions(),
			Partition: 0,
			TxnlID:    "tx-1",
			Factory:   factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Params: CloseParams{
			Ctx: t.Context(),
		},
		Want: CloseWant{
			Error: wantError,
			Mocks: []*mok.Mock{producer.Mock},
		},
	}
}
