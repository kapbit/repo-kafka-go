package repokafka

import (
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	bhdlr "github.com/kapbit/repo-kafka-go/partition/batch_handler"
)

type KafkaProducerFactory struct {
	ConfigMap kafka.ConfigMap
}

func (f KafkaProducerFactory) Create(txnlID string) (bhdlr.KafkaProducer, error) {
	v, err := f.ConfigMap.Get("transactional.id", "")
	if err != nil {
		return nil, err
	}
	if v == "" {
		f.ConfigMap.SetKey("transactional.id", txnlID)
	}
	return kafka.NewProducer(&f.ConfigMap)
}
