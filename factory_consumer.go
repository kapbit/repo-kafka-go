package repokafka

import (
	"fmt"
	"maps"
	"time"

	rdr "github.com/kapbit/repo-kafka-go/partition/reader"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type KafkaConsumerFactory struct {
	ConfigMap kafka.ConfigMap
}

func (f KafkaConsumerFactory) Create(nodeID string, partition int, serviceBundleName string) (
	rdr.KafkaConsumer, error,
) {
	configMap := maps.Clone(f.ConfigMap)
	// TODO Do we need group.id here?
	configMap.SetKey("group.id", makeGroupID(partition, serviceBundleName))
	// Create consumer with read_committed isolation level
	return kafka.NewConsumer(&configMap)
}

// TODO
func makeGroupID(partition int, serviceBundleName string) string {
	return fmt.Sprintf("kapbit-%s-reader-%d-%d",
		serviceBundleName, partition, time.Now().UnixNano())
}
