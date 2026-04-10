package reader

import (
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type KafkaConsumer interface {
	Assign(partitions []kafka.TopicPartition) error
	Unassign() error
	Poll(timeoutMs int) kafka.Event
	Position(partitions []kafka.TopicPartition) (pos []kafka.TopicPartition, err error)
	QueryWatermarkOffsets(topic string, partition int32, timeoutMs int) (
		low, high int64, err error)
	Close() error
}

type KafkaConsumerFactory interface {
	Create(nodeID string, partition int, serviceBundleName string) (KafkaConsumer, error)
}
