package reader

import (
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/repo-go/logstore"
	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	asserterror "github.com/ymz-ncnk/assert/error"
)

func CaseEndOffsetSuccess(t *testing.T) EndOffsetTestCase {
	var (
		name     = "Should successfully return end offset"
		consumer = mocks.NewKafkaConsumerMock()
		factory  = mocks.NewKafkaConsumerFactoryMock()
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	// Mock QueryWatermarkOffsets to return low=0, high=100
	// EndOffset should return high = 100
	consumer.RegisterQueryWatermarkOffsets(
		func(topic string, partition int32, timeoutMs int) (low, high int64, err error) {
			asserterror.Equal(t, topic, common.DefaultOptions().EventsTopic)
			asserterror.Equal(t, partition, int32(0))
			return 0, 100, nil
		},
	)

	return EndOffsetTestCase{
		Name: name,
		Setup: EndOffsetSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts:    []rdr.SetOption{rdr.WithLogger(test.NopLogger)},
		},
		Params: EndOffsetParams{
			LogType: logstore.LogTypeEvent,
		},
		Want: EndOffsetWant{
			Offset: 100,
			Error:  nil,
		},
	}
}

func CaseEndOffsetEmptyTopic(t *testing.T) EndOffsetTestCase {
	var (
		name     = "Should return 0 for empty topic"
		consumer = mocks.NewKafkaConsumerMock()
		factory  = mocks.NewKafkaConsumerFactoryMock()
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	// Mock QueryWatermarkOffsets to return low=0, high=0 (empty topic)
	// EndOffset should return 0
	consumer.RegisterQueryWatermarkOffsets(
		func(topic string, partition int32, timeoutMs int) (low, high int64, err error) {
			asserterror.Equal(t, topic, common.DefaultOptions().EventsTopic)
			asserterror.Equal(t, partition, int32(0))
			return 0, 0, nil
		},
	)

	return EndOffsetTestCase{
		Name: name,
		Setup: EndOffsetSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts:    []rdr.SetOption{rdr.WithLogger(test.NopLogger)},
		},
		Params: EndOffsetParams{
			LogType: logstore.LogTypeEvent,
		},
		Want: EndOffsetWant{
			Offset: 0,
			Error:  nil,
		},
	}
}

func CaseEndOffsetQueryError(t *testing.T) EndOffsetTestCase {
	var (
		name        = "Should return error when QueryWatermarkOffsets fails"
		consumer    = mocks.NewKafkaConsumerMock()
		factory     = mocks.NewKafkaConsumerFactoryMock()
		kafkaErr    = kafka.NewError(kafka.ErrUnknown, "failed to query watermarks", false)
		expectedErr = common.MapKafkaError(kafkaErr)
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	// Mock QueryWatermarkOffsets to return an error
	consumer.RegisterQueryWatermarkOffsets(
		func(topic string, partition int32, timeoutMs int) (low, high int64, err error) {
			asserterror.Equal(t, topic, common.DefaultOptions().EventsTopic)
			asserterror.Equal(t, partition, int32(0))
			return 0, 0, kafkaErr
		},
	)

	return EndOffsetTestCase{
		Name: name,
		Setup: EndOffsetSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []rdr.SetOption{
				rdr.WithLogger(test.NopLogger),
			},
		},
		Params: EndOffsetParams{
			LogType: logstore.LogTypeEvent,
		},
		Want: EndOffsetWant{
			Offset: -1,
			Error:  expectedErr,
		},
	}
}

func CaseEndOffsetCheckpoint(t *testing.T) EndOffsetTestCase {
	var (
		name     = "Should successfully return checkpoint end offset"
		consumer = mocks.NewKafkaConsumerMock()
		factory  = mocks.NewKafkaConsumerFactoryMock()
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	// Mock QueryWatermarkOffsets for checkpoint topic
	// EndOffset should return high = 50
	consumer.RegisterQueryWatermarkOffsets(
		func(topic string, partition int32, timeoutMs int) (low, high int64, err error) {
			asserterror.Equal(t, topic, common.DefaultOptions().CheckpointsTopic)
			asserterror.Equal(t, partition, int32(0))
			return 0, 50, nil
		},
	)

	return EndOffsetTestCase{
		Name: name,
		Setup: EndOffsetSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts:    []rdr.SetOption{rdr.WithLogger(test.NopLogger)},
		},
		Params: EndOffsetParams{
			LogType: logstore.LogTypeCheckpoint,
		},
		Want: EndOffsetWant{
			Offset: 50,
			Error:  nil,
		},
	}
}
