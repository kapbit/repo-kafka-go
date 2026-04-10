package partition

import "github.com/confluentinc/confluent-kafka-go/v2/kafka"

type KafkaAdmin interface {
	GetMetadata(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error)
	Close()
}

type KafkaAdminFactory interface {
	Create() (KafkaAdmin, error)
}

// type KafkaAdminFactoryFn func(configMap *kafka.ConfigMap) (KafkaAdmin, error)
//
// func (f KafkaAdminFactoryFn) Create(configMap *kafka.ConfigMap) (KafkaAdmin,
// 	error,
// ) {
// 	return f(configMap)
// }
//
// func DefaultKafkaAdminFactory(configMap *kafka.ConfigMap) (KafkaAdmin, error) {
// 	return kafka.NewAdminClient(configMap)
// }
