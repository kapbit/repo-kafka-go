package reader

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	evs "github.com/kapbit/kapbit-go/event/store"
	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"
	"github.com/kapbit/repo-kafka-go/test"

	"github.com/kapbit/kapbit-go/codes"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

func CaseEventsRangeSuccess(t *testing.T) EventsRangeTestCase {
	var (
		name              = "Should successfully read events range"
		consumer          = mocks.NewKafkaConsumerMock()
		factory           = mocks.NewKafkaConsumerFactoryMock()
		from        int64 = 100
		to          int64 = 103
		eventsTopic       = common.DefaultOptions().EventsTopic

		event1 = evs.EventRecord{Key: "key1", Payload: []byte("event1")}
		event2 = evs.EventRecord{Key: "key2", Payload: []byte("event2")}
		event3 = evs.EventRecord{Key: "key3", Payload: []byte("event3")}

		receivedEvents []evs.EventRecord
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	// Setup consumer expectations
	consumer.RegisterAssign(
		func(partitions []kafka.TopicPartition) error {
			asserterror.Equal(t, len(partitions), 1)
			asserterror.Equal(t, *partitions[0].Topic, eventsTopic)
			asserterror.Equal(t, partitions[0].Partition, int32(0))
			asserterror.Equal(t, partitions[0].Offset, kafka.Offset(from))
			return nil
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return &kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic:     &eventsTopic,
					Partition: 0,
					Offset:    kafka.Offset(100),
				},
				Key:   []byte(event1.Key),
				Value: event1.Payload,
			}
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return &kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic:     &eventsTopic,
					Partition: 0,
					Offset:    kafka.Offset(101),
				},
				Key:   []byte(event2.Key),
				Value: event2.Payload,
			}
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return &kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic:     &eventsTopic,
					Partition: 0,
					Offset:    kafka.Offset(102),
				},
				Key:   []byte(event3.Key),
				Value: event3.Payload,
			}
		},
	).RegisterUnassign(
		func() error {
			return nil
		},
	)

	callback := func(offset int64, record evs.EventRecord) (bool, error) {
		receivedEvents = append(receivedEvents, record)
		return false, nil
	}

	return EventsRangeTestCase{
		Name: name,
		Setup: EventsRangeSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []rdr.SetOption{
				rdr.WithLogger(test.NopLogger),
			},
		},
		Params: EventsRangeParams{
			Timeout:  time.Second,
			From:     from,
			To:       to,
			Callback: callback,
		},
		Want: EventsRangeWant{
			Error: nil,
			Check: func(t *testing.T) {
				asserterror.Equal(t, len(receivedEvents), 3)
				asserterror.Equal(t, receivedEvents[0].Key, event1.Key)
				asserterror.EqualDeep(t, receivedEvents[0].Payload, event1.Payload)
				asserterror.Equal(t, receivedEvents[1].Key, event2.Key)
				asserterror.EqualDeep(t, receivedEvents[1].Payload, event2.Payload)
				asserterror.Equal(t, receivedEvents[2].Key, event3.Key)
				asserterror.EqualDeep(t, receivedEvents[2].Payload, event3.Payload)
			},
			Mocks: []*mok.Mock{consumer.Mock, factory.Mock},
		},
	}
}

func CaseEventsRangeAssignError(t *testing.T) EventsRangeTestCase {
	var (
		name              = "Should return error when consumer assign fails"
		consumer          = mocks.NewKafkaConsumerMock()
		factory           = mocks.NewKafkaConsumerFactoryMock()
		from        int64 = 100
		to          int64 = 103
		eventsTopic       = common.DefaultOptions().EventsTopic

		assignErr = kafka.NewError(kafka.ErrUnknown, "failed to assign partition", false)
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	// Setup consumer to fail on Assign
	consumer.RegisterAssign(
		func(partitions []kafka.TopicPartition) error {
			asserterror.Equal(t, len(partitions), 1)
			asserterror.Equal(t, *partitions[0].Topic, eventsTopic)
			asserterror.Equal(t, partitions[0].Partition, int32(0))
			asserterror.Equal(t, partitions[0].Offset, kafka.Offset(from))
			return assignErr
		},
	)

	callback := func(offset int64, record evs.EventRecord) (bool, error) {
		t.Fatal("callback should not be called when assign fails")
		return false, nil
	}

	expectedErr := codes.NewPersistenceError(assignErr, codes.PersistenceKindOther)

	return EventsRangeTestCase{
		Name: name,
		Setup: EventsRangeSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts:    []rdr.SetOption{rdr.WithLogger(test.NopLogger)},
		},
		Params: EventsRangeParams{
			Timeout:  time.Second,
			From:     from,
			To:       to,
			Callback: callback,
		},
		Want: EventsRangeWant{
			Error: expectedErr,
			Mocks: []*mok.Mock{consumer.Mock, factory.Mock},
		},
	}
}

func CaseEventsRangeContextCanceled(t *testing.T) EventsRangeTestCase {
	var (
		name              = "Should return error when context deadline exceeded"
		consumer          = mocks.NewKafkaConsumerMock()
		factory           = mocks.NewKafkaConsumerFactoryMock()
		from        int64 = 100
		to          int64 = 103
		eventsTopic       = common.DefaultOptions().EventsTopic
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	// Setup consumer expectations
	consumer.RegisterAssign(
		func(partitions []kafka.TopicPartition) error {
			asserterror.Equal(t, len(partitions), 1)
			asserterror.Equal(t, *partitions[0].Topic, eventsTopic)
			asserterror.Equal(t, partitions[0].Partition, int32(0))
			asserterror.Equal(t, partitions[0].Offset, kafka.Offset(from))
			return nil
		},
	).RegisterPollN(2,
		func(timeoutMs int) kafka.Event {
			time.Sleep(60 * time.Millisecond)
			// Return nil to simulate timeout/no message
			return nil
		},
	).RegisterUnassign(
		func() error {
			return nil
		},
	)

	callback := func(offset int64, record evs.EventRecord) (bool, error) {
		t.Fatal("callback should not be called when context is canceled")
		return false, nil
	}

	expectedErr := context.DeadlineExceeded

	return EventsRangeTestCase{
		Name: name,
		Setup: EventsRangeSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []rdr.SetOption{
				rdr.WithLogger(test.NopLogger),
			},
		},
		Params: EventsRangeParams{
			Timeout:  100 * time.Millisecond, // Short timeout to trigger context cancellation
			From:     from,
			To:       to,
			Callback: callback,
		},
		Want: EventsRangeWant{
			Error: expectedErr,
			Mocks: []*mok.Mock{consumer.Mock, factory.Mock},
		},
	}
}

func CaseEventsRangeHandlerError(t *testing.T) EventsRangeTestCase {
	var (
		name              = "Should return error when message handler returns error"
		consumer          = mocks.NewKafkaConsumerMock()
		factory           = mocks.NewKafkaConsumerFactoryMock()
		from        int64 = 100
		to          int64 = 103
		eventsTopic       = common.DefaultOptions().EventsTopic

		event1 = evs.EventRecord{Key: "key1", Payload: []byte("event1")}

		handlerErr = fmt.Errorf("handler error")
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	// Setup consumer expectations
	consumer.RegisterAssign(
		func(partitions []kafka.TopicPartition) error {
			asserterror.Equal(t, len(partitions), 1)
			asserterror.Equal(t, *partitions[0].Topic, eventsTopic)
			asserterror.Equal(t, partitions[0].Partition, int32(0))
			asserterror.Equal(t, partitions[0].Offset, kafka.Offset(from))
			return nil
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return &kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic:     &eventsTopic,
					Partition: 0,
					Offset:    kafka.Offset(100),
				},
				Key:   []byte(event1.Key),
				Value: event1.Payload,
			}
		},
	).RegisterUnassign(
		func() error {
			return nil
		},
	)

	callback := func(offset int64, record evs.EventRecord) (bool, error) {
		return false, handlerErr
	}

	return EventsRangeTestCase{
		Name: name,
		Setup: EventsRangeSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []rdr.SetOption{
				rdr.WithLogger(test.NopLogger),
			},
		},
		Params: EventsRangeParams{
			Timeout:  time.Second,
			From:     from,
			To:       to,
			Callback: callback,
		},
		Want: EventsRangeWant{
			Error: handlerErr,
			Mocks: []*mok.Mock{consumer.Mock, factory.Mock},
		},
	}
}

func CaseEventsRangeHandlerStop(t *testing.T) EventsRangeTestCase {
	var (
		name              = "Should stop processing when handler returns stop=true"
		consumer          = mocks.NewKafkaConsumerMock()
		factory           = mocks.NewKafkaConsumerFactoryMock()
		from        int64 = 100
		to          int64 = 103
		eventsTopic       = common.DefaultOptions().EventsTopic

		event1 = evs.EventRecord{Key: "key1", Payload: []byte("event1")}

		receivedEvents []evs.EventRecord
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	// Setup consumer expectations
	consumer.RegisterAssign(
		func(partitions []kafka.TopicPartition) error {
			asserterror.Equal(t, len(partitions), 1)
			asserterror.Equal(t, *partitions[0].Topic, eventsTopic)
			asserterror.Equal(t, partitions[0].Partition, int32(0))
			asserterror.Equal(t, partitions[0].Offset, kafka.Offset(from))
			return nil
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return &kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic:     &eventsTopic,
					Partition: 0,
					Offset:    kafka.Offset(100),
				},
				Key:   []byte(event1.Key),
				Value: event1.Payload,
			}
		},
	).RegisterUnassign(
		func() error {
			return nil
		},
	)

	callback := func(offset int64, record evs.EventRecord) (bool, error) {
		receivedEvents = append(receivedEvents, record)
		// Stop after first message
		return true, nil
	}

	return EventsRangeTestCase{
		Name: name,
		Setup: EventsRangeSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []rdr.SetOption{
				rdr.WithLogger(test.NopLogger),
			},
		},
		Params: EventsRangeParams{
			Timeout:  time.Second,
			From:     from,
			To:       to,
			Callback: callback,
		},
		Want: EventsRangeWant{
			Error: nil,
			Check: func(t *testing.T) {
				// Should only process one event before stopping
				asserterror.Equal(t, len(receivedEvents), 1)
				asserterror.Equal(t, receivedEvents[0].Key, event1.Key)
				asserterror.EqualDeep(t, receivedEvents[0].Payload, event1.Payload)
			},
			Mocks: []*mok.Mock{consumer.Mock, factory.Mock},
		},
	}
}

func CaseEventsRangeIgnorableKafkaError(t *testing.T) EventsRangeTestCase {
	var (
		name              = "Should continue polling after ignorable kafka errors"
		consumer          = mocks.NewKafkaConsumerMock()
		factory           = mocks.NewKafkaConsumerFactoryMock()
		from        int64 = 100
		to          int64 = 102
		eventsTopic       = common.DefaultOptions().EventsTopic

		event1 = evs.EventRecord{Key: "key1", Payload: []byte("event1")}
		event2 = evs.EventRecord{Key: "key2", Payload: []byte("event2")}

		receivedEvents []evs.EventRecord
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	// Setup consumer expectations
	consumer.RegisterAssign(
		func(partitions []kafka.TopicPartition) error {
			asserterror.Equal(t, len(partitions), 1)
			asserterror.Equal(t, *partitions[0].Topic, eventsTopic)
			asserterror.Equal(t, partitions[0].Partition, int32(0))
			asserterror.Equal(t, partitions[0].Offset, kafka.Offset(from))
			return nil
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return &kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic:     &eventsTopic,
					Partition: 0,
					Offset:    kafka.Offset(100),
				},
				Key:   []byte(event1.Key),
				Value: event1.Payload,
			}
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return kafka.NewError(kafka.ErrTimedOut, "timeout", false)
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return kafka.NewError(kafka.ErrPartitionEOF, "partition eof", false)
		},
	).RegisterPoll(
		func(timeoutMs int) kafka.Event {
			return &kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic:     &eventsTopic,
					Partition: 0,
					Offset:    kafka.Offset(101),
				},
				Key:   []byte(event2.Key),
				Value: event2.Payload,
			}
		},
	).RegisterUnassign(
		func() error {
			return nil
		},
	)

	callback := func(offset int64, record evs.EventRecord) (bool, error) {
		receivedEvents = append(receivedEvents, record)
		return false, nil
	}

	return EventsRangeTestCase{
		Name: name,
		Setup: EventsRangeSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts: []rdr.SetOption{
				rdr.WithLogger(test.NopLogger),
			},
		},
		Params: EventsRangeParams{
			Timeout:  time.Second,
			From:     from,
			To:       to,
			Callback: callback,
		},
		Want: EventsRangeWant{
			Error: nil,
			Check: func(t *testing.T) {
				// Should successfully process both messages despite ignorable errors
				asserterror.Equal(t, len(receivedEvents), 2)
				asserterror.Equal(t, receivedEvents[0].Key, event1.Key)
				asserterror.EqualDeep(t, receivedEvents[0].Payload, event1.Payload)
				asserterror.Equal(t, receivedEvents[1].Key, event2.Key)
				asserterror.EqualDeep(t, receivedEvents[1].Payload, event2.Payload)
			},
			Mocks: []*mok.Mock{consumer.Mock, factory.Mock},
		},
	}
}

func CaseEventsRangeTransportError(t *testing.T) EventsRangeTestCase {
	var (
		name           = "Should return mapped error if transport error occurs"
		consumer       = mocks.NewKafkaConsumerMock()
		factory        = mocks.NewKafkaConsumerFactoryMock()
		from     int64 = 100
		to       int64 = 101

		// Non-ignorable Kafka error
		transportErr = kafka.NewError(kafka.ErrTransport, "transport failure", false)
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
			return transportErr
		},
	).RegisterUnassign(
		func() error {
			return nil
		},
	)

	callback := func(offset int64, record evs.EventRecord) (bool, error) {
		return false, nil
	}

	return EventsRangeTestCase{
		Name: name,
		Setup: EventsRangeSetup{
			Logger:  test.NopLogger,
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
			Opts:    []rdr.SetOption{rdr.WithLogger(test.NopLogger)},
		},
		Params: EventsRangeParams{
			Timeout:  time.Second,
			From:     from,
			To:       to,
			Callback: callback,
		},
		Want: EventsRangeWant{
			Error: common.MapKafkaError(transportErr),
			Mocks: []*mok.Mock{consumer.Mock, factory.Mock},
		},
	}
}

func CaseEventsRangeEmptyRange(t *testing.T) EventsRangeTestCase {
	var (
		name     = "Should return nil if to <= from in EventsRange"
		consumer = mocks.NewKafkaConsumerMock()
		factory  = mocks.NewKafkaConsumerFactoryMock()
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	return EventsRangeTestCase{
		Name: name,
		Setup: EventsRangeSetup{
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
		},
		Params: EventsRangeParams{
			From: 100,
			To:   100,
		},
		Want: EventsRangeWant{
			Error: nil,
			Mocks: []*mok.Mock{factory.Mock},
		},
	}
}

func CaseUnassignError(t *testing.T) EventsRangeTestCase {
	var (
		name     = "Should log but NOT return error if Unassign fails"
		consumer = mocks.NewKafkaConsumerMock()
		factory  = mocks.NewKafkaConsumerFactoryMock()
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
			return nil
		},
	).RegisterPosition(
		func(partitions []kafka.TopicPartition) ([]kafka.TopicPartition, error) {
			return []kafka.TopicPartition{{Offset: 101}}, nil
		},
	).RegisterUnassign(
		func() error {
			return fmt.Errorf("unassign error")
		},
	)

	return EventsRangeTestCase{
		Name: name,
		Setup: EventsRangeSetup{
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
		},
		Params: EventsRangeParams{
			Timeout: 1 * time.Second,
			From:    100,
			To:      101,
		},
		Want: EventsRangeWant{
			Error: nil,
			Mocks: []*mok.Mock{consumer.Mock, factory.Mock},
		},
	}
}

func CaseEventsRangeToMinusOne(t *testing.T) EventsRangeTestCase {
	var (
		name     = "Should return nil if to == -1 in EventsRange"
		consumer = mocks.NewKafkaConsumerMock()
		factory  = mocks.NewKafkaConsumerFactoryMock()
	)

	factory.RegisterCreate(
		func(nodeID string, partition int, serviceBundleName string) (rdr.KafkaConsumer, error) {
			return consumer, nil
		},
	)

	return EventsRangeTestCase{
		Name: name,
		Setup: EventsRangeSetup{
			NodeID:  "node-0",
			Common:  common.DefaultOptions(),
			Factory: factory,
		},
		Params: EventsRangeParams{
			From: 100,
			To:   -1,
		},
		Want: EventsRangeWant{
			Error: nil,
			Mocks: []*mok.Mock{factory.Mock},
		},
	}
}
