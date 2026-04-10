package batchhandler

import (
	"context"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// KafkaProducer is an interface for a Kafka producer with transactional support.
type KafkaProducer interface {
	InitTransactions(ctx context.Context) error

	BeginTransaction() error
	CommitTransaction(ctx context.Context) error
	AbortTransaction(ctx context.Context) error

	Produce(msg *kafka.Message, deliveryChan chan kafka.Event) error
	Events() chan kafka.Event
	Flush(timeoutMs int) int

	Close()
}

// KafkaProducerFactory is a factory for creating KafkaProducer instances.
type KafkaProducerFactory interface {
	Create(txnlID string) (KafkaProducer, error)
}
