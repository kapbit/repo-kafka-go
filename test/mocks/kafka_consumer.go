package mocks

import (
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/repo-kafka-go/partition/reader"
	"github.com/ymz-ncnk/mok"
)

// KafkaConsumerMock is a mock implementation of the reader.KafkaConsumer interface.
type KafkaConsumerMock struct {
	*mok.Mock
}

// NewKafkaConsumerMock returns a new instance of KafkaConsumerMock.
func NewKafkaConsumerMock() KafkaConsumerMock {
	return KafkaConsumerMock{mok.New("KafkaConsumer")}
}

// --- Function types for registering mock behavior ---

type (
	AssignFn                func(partitions []kafka.TopicPartition) error
	UnassignFn              func() error
	PollFn                  func(timeoutMs int) kafka.Event
	QueryWatermarkOffsetsFn func(topic string, partition int32, timeoutMs int) (low, high int64, err error)
	ConsumerCloseFn         func() error
	PositionFn              func(partitions []kafka.TopicPartition) (pos []kafka.TopicPartition, err error)
)

// --- Register methods ---

func (m KafkaConsumerMock) RegisterAssign(fn AssignFn) KafkaConsumerMock {
	m.Register("Assign", fn)
	return m
}

func (m KafkaConsumerMock) RegisterUnassign(fn UnassignFn) KafkaConsumerMock {
	m.Register("Unassign", fn)
	return m
}

func (m KafkaConsumerMock) RegisterPoll(fn PollFn) KafkaConsumerMock {
	m.Register("Poll", fn)
	return m
}

func (m KafkaConsumerMock) RegisterPollN(n int, fn PollFn) KafkaConsumerMock {
	m.RegisterN("Poll", n, fn)
	return m
}

func (m KafkaConsumerMock) RegisterQueryWatermarkOffsets(fn QueryWatermarkOffsetsFn) KafkaConsumerMock {
	m.Register("QueryWatermarkOffsets", fn)
	return m
}

func (m KafkaConsumerMock) RegisterClose(fn ConsumerCloseFn) KafkaConsumerMock {
	m.Register("Close", fn)
	return m
}

func (m KafkaConsumerMock) RegisterPosition(fn PositionFn) KafkaConsumerMock {
	m.Register("Position", fn)
	return m
}

// --- Interface method implementations ---

func (m KafkaConsumerMock) Assign(partitions []kafka.TopicPartition) error {
	res, err := m.Call("Assign", partitions)
	if err != nil {
		panic(err)
	}
	e, _ := res[0].(error)
	return e
}

func (m KafkaConsumerMock) Unassign() error {
	res, err := m.Call("Unassign")
	if err != nil {
		panic(err)
	}
	e, _ := res[0].(error)
	return e
}

func (m KafkaConsumerMock) Poll(timeoutMs int) kafka.Event {
	res, err := m.Call("Poll", timeoutMs)
	if err != nil {
		panic(err)
	}
	event, _ := res[0].(kafka.Event)
	return event
}

func (m KafkaConsumerMock) QueryWatermarkOffsets(topic string, partition int32, timeoutMs int) (low, high int64, err error) {
	res, callErr := m.Call("QueryWatermarkOffsets", topic, partition, timeoutMs)
	if callErr != nil {
		panic(callErr)
	}
	low, _ = res[0].(int64)
	high, _ = res[1].(int64)
	err, _ = res[2].(error)
	return
}

func (m KafkaConsumerMock) Close() error {
	res, err := m.Call("Close")
	if err != nil {
		panic(err)
	}
	e, _ := res[0].(error)
	return e
}

func (m KafkaConsumerMock) Position(partitions []kafka.TopicPartition) (pos []kafka.TopicPartition, err error) {
	res, callErr := m.Call("Position", partitions)
	if callErr != nil {
		return nil, nil
	}
	pos, _ = res[0].([]kafka.TopicPartition)
	err, _ = res[1].(error)
	return
}

// Ensure KafkaConsumerMock implements reader.KafkaConsumer
var _ reader.KafkaConsumer = (*KafkaConsumerMock)(nil)
