package reader

import (
	"testing"
	"time"

	"github.com/kapbit/repo-kafka-go/test"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/kapbit-go/codes"
	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"

	"github.com/kapbit/repo-kafka-go/test/mocks"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

func CaseCheckpointsRangeSuccess(t *testing.T) CheckpointRangeTestCase {
	var (
		name             = "Should successfully read checkpoints range"
		consumer         = mocks.NewKafkaConsumerMock()
		factory          = mocks.NewKafkaConsumerFactoryMock()
		from       int64 = 100
		to         int64 = 103
		chptsTopic       = common.DefaultOptions().CheckpointsTopic

		chpt1 int64 = 1000
		chpt2 int64 = 2000
		chpt3 int64 = 3000

		receivedChpts []int64
		codec         = common.ChptCodec{}
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	// Encode checkpoints
	chpt1Data := codec.Marshal(chpt1)
	chpt2Data := codec.Marshal(chpt2)
	chpt3Data := codec.Marshal(chpt3)

	// Setup consumer expectations
	consumer.RegisterAssign(
		func(partitions []kafka.TopicPartition) error {
			asserterror.Equal(t, len(partitions), 1)
			asserterror.Equal(t, *partitions[0].Topic, chptsTopic)
			asserterror.Equal(t, partitions[0].Partition, int32(0))
			asserterror.Equal(t, partitions[0].Offset, kafka.Offset(from))
			return nil
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return &kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic:     &chptsTopic,
					Partition: 0,
					Offset:    kafka.Offset(100),
				},
				Value: chpt1Data,
			}
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return &kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic:     &chptsTopic,
					Partition: 0,
					Offset:    kafka.Offset(101),
				},
				Value: chpt2Data,
			}
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return &kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic:     &chptsTopic,
					Partition: 0,
					Offset:    kafka.Offset(102),
				},
				Value: chpt3Data,
			}
		},
	).RegisterUnassign(
		func() error {
			return nil
		},
	)

	callback := func(offset int64, chpt int64) (bool, error) {
		receivedChpts = append(receivedChpts, chpt)
		return false, nil
	}

	return CheckpointRangeTestCase{
		Name: name,
		Setup: CheckpointRangeSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []rdr.SetOption{
				rdr.WithLogger(test.NopLogger),
			},
		},
		Params: CheckpointRangeParams{
			Timeout:  time.Second,
			From:     from,
			To:       to,
			Callback: callback,
		},
		Want: CheckpointRangeWant{
			Error: nil,
			Check: func(t *testing.T) {
				asserterror.Equal(t, len(receivedChpts), 3)
				asserterror.Equal(t, receivedChpts[0], chpt1)
				asserterror.Equal(t, receivedChpts[1], chpt2)
				asserterror.Equal(t, receivedChpts[2], chpt3)
			},
			Mocks: []*mok.Mock{consumer.Mock, factory.Mock},
		},
	}
}

func CaseCheckpointsRangeDecodeError(t *testing.T) CheckpointRangeTestCase {
	var (
		name             = "Should return DecodeError if checkpoint unmarshaling fails"
		consumer         = mocks.NewKafkaConsumerMock()
		factory          = mocks.NewKafkaConsumerFactoryMock()
		from       int64 = 100
		to         int64 = 101
		chptsTopic       = common.DefaultOptions().CheckpointsTopic

		// Invalid data for checkpoint (not a varint)
		invalidData = []byte{0xFF, 0xFF, 0xFF}
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	consumer.RegisterAssign(
		func(partitions []kafka.TopicPartition) error {
			return nil
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return &kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic:     &chptsTopic,
					Partition: 0,
					Offset:    kafka.Offset(100),
				},
				Value: invalidData,
			}
		},
	).RegisterUnassign(
		func() error {
			return nil
		},
	)

	callback := func(offset int64, chpt int64) (bool, error) {
		return false, nil
	}

	_, cause := common.ChptCodec{}.Unmarshal(invalidData)
	return CheckpointRangeTestCase{
		Name: name,
		Setup: CheckpointRangeSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts:    []rdr.SetOption{rdr.WithLogger(test.NopLogger)},
		},
		Params: CheckpointRangeParams{
			Timeout:  time.Second,
			From:     from,
			To:       to,
			Callback: callback,
		},
		Want: CheckpointRangeWant{
			Error: codes.NewDecodeError("checkpoint",
				"failed to unmarshal checkpoint at offset 100", cause),
			Mocks: []*mok.Mock{consumer.Mock, factory.Mock},
		},
	}
}

func CaseCheckpointsRangeEmptyRange(t *testing.T) CheckpointRangeTestCase {
	var (
		name     = "Should return nil if to <= from in CheckpointsRange"
		consumer = mocks.NewKafkaConsumerMock()
		factory  = mocks.NewKafkaConsumerFactoryMock()
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	return CheckpointRangeTestCase{
		Name: name,
		Setup: CheckpointRangeSetup{
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts:    []rdr.SetOption{rdr.WithLogger(test.NopLogger)},
		},
		Params: CheckpointRangeParams{
			From: 100,
			To:   99,
		},
		Want: CheckpointRangeWant{
			Error: nil,
			Mocks: []*mok.Mock{factory.Mock},
		},
	}
}
