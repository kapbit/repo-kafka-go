package mocks

import (
	bhdlr "github.com/kapbit/repo-kafka-go/partition/batch_handler"
	"github.com/ymz-ncnk/mok"
)

// KafkaProducerFactoryMock is a mock implementation of the pbh.KafkaProducerFactory interface.
type KafkaProducerFactoryMock struct {
	*mok.Mock
}

// NewKafkaProducerFactoryMock returns a new instance of KafkaProducerFactoryMock.
func NewKafkaProducerFactoryMock() KafkaProducerFactoryMock {
	return KafkaProducerFactoryMock{mok.New("KafkaProducerFactory")}
}

// --- Function types for registering mock behavior ---

type CreateKafkaProducerFn func(txnlID string) (bhdlr.KafkaProducer, error)

// --- Register methods ---

func (m KafkaProducerFactoryMock) RegisterCreate(fn CreateKafkaProducerFn) KafkaProducerFactoryMock {
	m.Register("Create", fn)
	return m
}

func (m KafkaProducerFactoryMock) RegisterNCreate(n int, fn CreateKafkaProducerFn) KafkaProducerFactoryMock {
	m.RegisterN("Create", n, fn)
	return m
}

func (m KafkaProducerFactoryMock) UnregisterCreate() KafkaProducerFactoryMock {
	m.Unregister("Create")
	return m
}

// --- Interface method implementations ---

func (m KafkaProducerFactoryMock) Create(txnlID string) (bhdlr.KafkaProducer, error) {
	results, err := m.Call("Create", txnlID)
	if err != nil {
		panic(err)
	}
	p, _ := results[0].(bhdlr.KafkaProducer)
	e, _ := results[1].(error)
	return p, e
}
