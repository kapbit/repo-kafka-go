package reader

import (
	"fmt"
	"testing"
	"time"

	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	"github.com/ymz-ncnk/mok"
)

func CaseNewError(t *testing.T) NewTestCase {
	name := "Should return error if consumer creation fails"

	var (
		factory   = mocks.NewKafkaConsumerFactoryMock()
		createErr = fmt.Errorf("create error")
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return nil, createErr
		},
	)

	return NewTestCase{
		Name: name,
		Params: NewParams{
			NodeID:    "node-0",
			Partition: 0,
			Common:    common.DefaultOptions(),
			Factory:   factory,
			Opts:      []rdr.SetOption{rdr.WithLogger(test.NopLogger)},
		},
		Want: NewWant{
			Error: fmt.Errorf("create consumer: %w", createErr),
			Mocks: []*mok.Mock{factory.Mock},
		},
	}
}

func CaseOptionsInvalidPollTimeout(t *testing.T) NewTestCase {
	name := "Should return error if PollTimeout is invalid"

	return NewTestCase{
		Name: name,
		Params: NewParams{
			NodeID:    "node-0",
			Partition: 0,
			Common:    common.DefaultOptions(),
			Factory:   mocks.NewKafkaConsumerFactoryMock(),
			Opts: []rdr.SetOption{
				rdr.WithLogger(test.NopLogger),
				rdr.WithKafkaConsumerPollTimeout(0),
			},
		},
		Want: NewWant{
			Error: fmt.Errorf("PollTimeout must be a positive duration, got 0s"),
		},
	}
}

func CaseOptionsInvalidQueryTimeout(t *testing.T) NewTestCase {
	name := "Should return error if QueryTimeout is invalid"

	return NewTestCase{
		Name: name,
		Params: NewParams{
			NodeID:    "node-0",
			Partition: 0,
			Common:    common.DefaultOptions(),
			Factory:   mocks.NewKafkaConsumerFactoryMock(),
			Opts: []rdr.SetOption{
				rdr.WithLogger(test.NopLogger),
				rdr.WithKafkaConsumerQueryWatermarksTimeout(-1 * time.Second),
			},
		},
		Want: NewWant{
			Error: fmt.Errorf("QueryEndOffsetTimeout must be a positive duration, got -1s"),
		},
	}
}
