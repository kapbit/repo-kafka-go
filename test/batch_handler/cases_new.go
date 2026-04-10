package batchwriter

import (
	"context"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	bhdlr "github.com/kapbit/repo-kafka-go/partition/batch_handler"
	"github.com/kapbit/repo-kafka-go/partition/common"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	"github.com/ymz-ncnk/mok"
)

func CaseNewRetries(t *testing.T) NewTestCase {
	var (
		name         = "Should retry InitTransactions on retriable error"
		retriableErr = kafka.NewError(kafka.ErrCoordinatorLoadInProgress, "coordinator loading", false)
		callCount    = 0

		producer = mocks.NewKafkaProducerMock().RegisterInitTransactions(
			func(ctx context.Context) error {
				callCount++
				return retriableErr
			},
		).RegisterInitTransactions(
			func(ctx context.Context) error {
				callCount++
				return retriableErr
			},
		).RegisterInitTransactions(
			func(ctx context.Context) error {
				callCount++
				return retriableErr
			},
		).RegisterInitTransactions(
			func(ctx context.Context) error {
				callCount++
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

	return NewTestCase{
		Name: name,
		Params: NewParams{
			Ctx:       t.Context(),
			NodeID:    "node-0",
			Partition: 0,
			TxnlID:    "tx-1",
			Common:    common.DefaultOptions(),
			Factory:   factory,
			Opts: []bhdlr.SetOption{
				bhdlr.WithLogger(test.NopLogger),
			},
		},
		Want: NewWant{
			Error:     nil,
			CallCount: 4,
			Mocks:     []*mok.Mock{producer.Mock, factory.Mock},
		},
	}
}
