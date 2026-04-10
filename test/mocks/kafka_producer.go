package mocks

import (
	"context"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/ymz-ncnk/mok"
)

// KafkaProducerMock is a mock implementation of the KafkaProducer interface.
type KafkaProducerMock struct {
	*mok.Mock
}

// NewKafkaProducerMock returns a new instance of KafkaProducerMock.
func NewKafkaProducerMock() KafkaProducerMock {
	return KafkaProducerMock{mok.New("KafkaProducer")}
}

func (m KafkaProducerMock) RegisterInitTransactions(fn func(ctx context.Context) error) KafkaProducerMock {
	m.Register("InitTransactions", fn)
	return m
}

func (m KafkaProducerMock) RegisterBeginTransaction(fn func() error) KafkaProducerMock {
	m.Register("BeginTransaction", fn)
	return m
}

func (m KafkaProducerMock) RegisterCommitTransaction(fn func(ctx context.Context) error) KafkaProducerMock {
	m.Register("CommitTransaction", fn)
	return m
}

func (m KafkaProducerMock) RegisterAbortTransaction(fn func(ctx context.Context) error) KafkaProducerMock {
	m.Register("AbortTransaction", fn)
	return m
}

func (m KafkaProducerMock) RegisterProduce(fn func(msg *kafka.Message, deliveryChan chan kafka.Event) error) KafkaProducerMock {
	m.Register("Produce", fn)
	return m
}

func (m KafkaProducerMock) RegisterEvents(fn func() chan kafka.Event) KafkaProducerMock {
	m.Register("Events", fn)
	return m
}

func (m KafkaProducerMock) RegisterFlush(fn func(timeoutMs int) int) KafkaProducerMock {
	m.Register("Flush", fn)
	return m
}

func (m KafkaProducerMock) RegisterClose(fn func()) KafkaProducerMock {
	m.Register("Close", fn)
	return m
}

func (m KafkaProducerMock) InitTransactions(ctx context.Context) error {
	res, err := m.Call("InitTransactions", ctx)
	if err != nil {
		panic(err)
	}
	e, _ := res[0].(error)
	return e
}

func (m KafkaProducerMock) BeginTransaction() error {
	res, err := m.Call("BeginTransaction")
	if err != nil {
		panic(err)
	}
	e, _ := res[0].(error)
	return e
}

func (m KafkaProducerMock) CommitTransaction(ctx context.Context) error {
	res, err := m.Call("CommitTransaction", ctx)
	if err != nil {
		panic(err)
	}
	e, _ := res[0].(error)
	return e
}

func (m KafkaProducerMock) AbortTransaction(ctx context.Context) error {
	res, err := m.Call("AbortTransaction", ctx)
	if err != nil {
		panic(err)
	}
	e, _ := res[0].(error)
	return e
}

func (m KafkaProducerMock) Produce(msg *kafka.Message, deliveryChan chan kafka.Event) error {
	res, err := m.Call("Produce", msg, deliveryChan)
	if err != nil {
		panic(err)
	}
	e, _ := res[0].(error)
	return e
}

func (m KafkaProducerMock) Events() chan kafka.Event {
	res, err := m.Call("Events")
	if err != nil {
		panic(err)
	}
	ch, _ := res[0].(chan kafka.Event)
	return ch
}

func (m KafkaProducerMock) Flush(timeoutMs int) int {
	res, err := m.Call("Flush", timeoutMs)
	if err != nil {
		panic(err)
	}
	i, _ := res[0].(int)
	return i
}

func (m KafkaProducerMock) Close() {
	_, err := m.Call("Close")
	if err != nil {
		panic(err)
	}
}
