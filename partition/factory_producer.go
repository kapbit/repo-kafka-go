package partition

import (
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	bhdlr "github.com/kapbit/repo-kafka-go/partition/batch_handler"
)

type ProducerFactory struct {
	ConfigMap *kafka.ConfigMap
}

func (f ProducerFactory) Create() (bhdlr.KafkaProducer, error) {
	return kafka.NewProducer(f.ConfigMap)
}
