package mocks

import (
	"github.com/kapbit/repo-kafka-go/partition/reader"
	"github.com/ymz-ncnk/mok"
)

// KafkaConsumerFactoryMock is a mock implementation of the reader.KafkaConsumerFactory interface.
type KafkaConsumerFactoryMock struct {
	*mok.Mock
}

// NewKafkaConsumerFactoryMock returns a new instance of KafkaConsumerFactoryMock.
func NewKafkaConsumerFactoryMock() KafkaConsumerFactoryMock {
	return KafkaConsumerFactoryMock{mok.New("KafkaConsumerFactory")}
}

// --- Function types for registering mock behavior ---

type CreateConsumerFn func(nodeID string, partition int, serviceBundleName string) (reader.KafkaConsumer, error)

// --- Register methods ---

func (m KafkaConsumerFactoryMock) RegisterCreate(fn CreateConsumerFn) KafkaConsumerFactoryMock {
	m.Register("Create", fn)
	return m
}

// --- Interface method implementations ---

func (m KafkaConsumerFactoryMock) Create(nodeID string, partition int, serviceBundleName string) (reader.KafkaConsumer, error) {
	res, err := m.Call("Create", nodeID, partition, serviceBundleName)
	if err != nil {
		panic(err)
	}
	c, _ := res[0].(reader.KafkaConsumer)
	e, _ := res[1].(error)
	return c, e
}

// Ensure KafkaConsumerFactoryMock implements reader.KafkaConsumerFactory
var _ reader.KafkaConsumerFactory = (*KafkaConsumerFactoryMock)(nil)
