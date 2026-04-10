package repokafka

import (
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/repo-kafka-go/partition"
)

type KafkaAdminFactory struct {
	ConfigMap kafka.ConfigMap
}

func (f KafkaAdminFactory) Create() (partition.KafkaAdmin, error) {
	return kafka.NewAdminClient(&f.ConfigMap)
}
