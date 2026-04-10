package reader

import (
	"context"
	"fmt"
	"testing"

	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	"github.com/ymz-ncnk/mok"
)

func CaseCloseSuccess(t *testing.T) CloseTestCase {
	var (
		name     = "Should successfully close consumer"
		consumer = mocks.NewKafkaConsumerMock()
		factory  = mocks.NewKafkaConsumerFactoryMock()
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	consumer.RegisterClose(
		func() error {
			return nil
		},
	)

	return CloseTestCase{
		Name: name,
		Setup: CloseSetup{
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []rdr.SetOption{
				rdr.WithLogger(test.NopLogger),
			},
		},
		Params: CloseParams{
			Ctx: context.Background(),
		},
		Want: CloseWant{
			Error: nil,
			Mocks: []*mok.Mock{consumer.Mock, factory.Mock},
		},
	}
}

func CaseCloseError(t *testing.T) CloseTestCase {
	var (
		name       = "Should return error if consumer close fails"
		consumer   = mocks.NewKafkaConsumerMock()
		factory    = mocks.NewKafkaConsumerFactoryMock()
		closeErr   = fmt.Errorf("close error")
		wantSubErr = fmt.Errorf("close kafka consumer: %w", closeErr)
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	consumer.RegisterClose(
		func() error {
			return closeErr
		},
	)

	return CloseTestCase{
		Name: name,
		Setup: CloseSetup{
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []rdr.SetOption{
				rdr.WithLogger(test.NopLogger),
			},
		},
		Params: CloseParams{
			Ctx: context.Background(),
		},
		Want: CloseWant{
			Error: wantSubErr,
			Mocks: []*mok.Mock{consumer.Mock, factory.Mock},
		},
	}
}
