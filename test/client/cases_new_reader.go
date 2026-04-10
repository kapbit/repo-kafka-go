package client

import (
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/repo-kafka-go/partition"
	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	asserterror "github.com/ymz-ncnk/assert/error"
	assertfatal "github.com/ymz-ncnk/assert/fatal"
	"github.com/ymz-ncnk/mok"
)

func CaseClientNewReader(t *testing.T) NewReaderTestCase {
	name := "Should successfully create a new reader"

	var (
		admin  = mocks.NewKafkaAdminMock()
		af     = mocks.NewKafkaAdminFactoryMock()
		topics = common.DefaultOptions()
		cf     = mocks.NewKafkaConsumerFactoryMock()
	)

	af.RegisterCreate(func() (partition.KafkaAdmin, error) { return admin, nil })
	admin.RegisterGetMetadata(func(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error) {
		return &kafka.Metadata{
			Topics: map[string]kafka.TopicMetadata{
				topics.EventsTopic:      {Topic: topics.EventsTopic, Partitions: []kafka.PartitionMetadata{{ID: 0}}},
				topics.CheckpointsTopic: {Topic: topics.CheckpointsTopic, Partitions: []kafka.PartitionMetadata{{ID: 0}}},
			},
		}, nil
	}).RegisterClose(func() {})

	cf.RegisterCreate(func(nodeID string, partition int, serviceBundle string) (rdr.KafkaConsumer, error) {
		return mocks.NewKafkaConsumerMock(), nil
	})

	return NewReaderTestCase{
		Name: name,
		Setup: NewReaderSetup{
			NodeID:          "node-0",
			Common:          topics,
			AdminFactory:    af,
			ConsumerFactory: cf,
			Opts:            []partition.SetOption{partition.WithLogger(test.NopLogger)},
		},
		Params: NewReaderParams{
			Partition: 0,
		},
		Want: NewReaderWant{
			Check: func(t *testing.T, c *partition.Client) {
				r, err := c.NewReader(0)
				asserterror.EqualError(t, err, nil)
				assertfatal.Equal(t, r != nil, true, "reader is nil")
			},
			Mocks: []*mok.Mock{admin.Mock, af.Mock, cf.Mock},
		},
	}
}
