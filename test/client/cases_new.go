package client

import (
	"fmt"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/repo-kafka-go/partition"
	"github.com/kapbit/repo-kafka-go/partition/common"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	"github.com/ymz-ncnk/mok"
)

func CaseClientDiscoverPartitionsAdminError(t *testing.T) NewClientTestCase {
	name := "Should return error if admin client creation fails"

	var (
		af       = mocks.NewKafkaAdminFactoryMock()
		topics   = common.DefaultOptions()
		adminErr = fmt.Errorf("admin creation failed")
	)

	af.RegisterCreate(func() (partition.KafkaAdmin, error) { return nil, adminErr })

	return NewClientTestCase{
		Name: name,
		Setup: NewClientSetup{
			NodeID:       "node-0",
			Common:       topics,
			AdminFactory: af,
			Opts: []partition.SetOption{
				partition.WithLogger(test.NopLogger),
				partition.WithDiscoverPartitionsAttempts(1),
			},
		},
		Want: NewClientWant{
			Error: fmt.Errorf("discover partitions after 1 attempts: %w",
				fmt.Errorf("create admin client: %w", adminErr)),
			Mocks: []*mok.Mock{af.Mock},
		},
	}
}

func CaseClientDiscoverPartitionsMetadataError(t *testing.T) NewClientTestCase {
	name := "Should return error if GetMetadata fails"

	var (
		admin       = mocks.NewKafkaAdminMock()
		af          = mocks.NewKafkaAdminFactoryMock()
		topics      = common.DefaultOptions()
		metadataErr = kafka.NewError(kafka.ErrUnknown, "metadata error", false)
	)

	af.RegisterCreate(func() (partition.KafkaAdmin, error) { return admin, nil })
	admin.RegisterGetMetadata(func(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error) {
		return nil, metadataErr
	}).RegisterClose(func() {})

	return NewClientTestCase{
		Name: name,
		Setup: NewClientSetup{
			NodeID:       "node-0",
			Common:       topics,
			AdminFactory: af,
			Opts: []partition.SetOption{
				partition.WithLogger(test.NopLogger),
				partition.WithDiscoverPartitionsAttempts(1),
			},
		},
		Want: NewClientWant{
			Error: fmt.Errorf("discover partitions after 1 attempts: %w",
				common.MapKafkaError(metadataErr)),
			Mocks: []*mok.Mock{admin.Mock, af.Mock},
		},
	}
}

func CaseClientMinPartitionCountTopicNotFound(t *testing.T) NewClientTestCase {
	name := "Should return error if topic is missing in metadata"

	var (
		admin  = mocks.NewKafkaAdminMock()
		af     = mocks.NewKafkaAdminFactoryMock()
		topics = common.DefaultOptions()
	)

	af.RegisterCreate(func() (partition.KafkaAdmin, error) { return admin, nil })
	admin.RegisterGetMetadata(func(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error) {
		return &kafka.Metadata{
			Topics: map[string]kafka.TopicMetadata{
				topics.EventsTopic: {Topic: topics.EventsTopic, Partitions: []kafka.PartitionMetadata{{ID: 0}}},
				// CheckpointsTopic is missing
			},
		}, nil
	}).RegisterClose(func() {})

	return NewClientTestCase{
		Name: name,
		Setup: NewClientSetup{
			NodeID:       "node-0",
			Common:       topics,
			AdminFactory: af,
			Opts: []partition.SetOption{
				partition.WithLogger(test.NopLogger),
				partition.WithDiscoverPartitionsAttempts(1),
			},
		},
		Want: NewClientWant{
			Error: fmt.Errorf("discover partitions after 1 attempts: %w",
				fmt.Errorf("topic %q not found in cluster metadata", topics.CheckpointsTopic)),
			Mocks: []*mok.Mock{admin.Mock, af.Mock},
		},
	}
}

func CaseClientMinPartitionCountZeroPartitions(t *testing.T) NewClientTestCase {
	name := "Should return error if topic has 0 partitions"

	var (
		admin  = mocks.NewKafkaAdminMock()
		af     = mocks.NewKafkaAdminFactoryMock()
		topics = common.DefaultOptions()
	)

	af.RegisterCreate(func() (partition.KafkaAdmin, error) { return admin, nil })
	admin.RegisterGetMetadata(func(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error) {
		return &kafka.Metadata{
			Topics: map[string]kafka.TopicMetadata{
				topics.EventsTopic:      {Topic: topics.EventsTopic, Partitions: []kafka.PartitionMetadata{{ID: 0}}},
				topics.CheckpointsTopic: {Topic: topics.CheckpointsTopic, Partitions: []kafka.PartitionMetadata{}},
			},
		}, nil
	}).RegisterClose(func() {})

	return NewClientTestCase{
		Name: name,
		Setup: NewClientSetup{
			NodeID:       "node-0",
			Common:       topics,
			AdminFactory: af,
			Opts: []partition.SetOption{
				partition.WithLogger(test.NopLogger),
				partition.WithDiscoverPartitionsAttempts(1),
			},
		},
		Want: NewClientWant{
			Error: fmt.Errorf("discover partitions after 1 attempts: %w",
				fmt.Errorf("topic %q exists but has 0 partitions", topics.CheckpointsTopic)),
			Mocks: []*mok.Mock{admin.Mock, af.Mock},
		},
	}
}

func CaseClientMinPartitionCountKafkaError(t *testing.T) NewClientTestCase {
	name := "Should return error if topic metadata has a Kafka error"

	var (
		admin    = mocks.NewKafkaAdminMock()
		af       = mocks.NewKafkaAdminFactoryMock()
		topics   = common.DefaultOptions()
		topicErr = kafka.NewError(kafka.ErrTopicException, "topic exception", false)
	)

	af.RegisterCreate(func() (partition.KafkaAdmin, error) { return admin, nil })
	admin.RegisterGetMetadata(func(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error) {
		return &kafka.Metadata{
			Topics: map[string]kafka.TopicMetadata{
				topics.EventsTopic: {Topic: topics.EventsTopic, Partitions: []kafka.PartitionMetadata{{ID: 0}}},
				topics.CheckpointsTopic: {
					Topic: topics.CheckpointsTopic,
					Error: topicErr,
				},
			},
		}, nil
	}).RegisterClose(func() {})

	return NewClientTestCase{
		Name: name,
		Setup: NewClientSetup{
			NodeID:       "node-0",
			Common:       topics,
			AdminFactory: af,
			Opts: []partition.SetOption{
				partition.WithLogger(test.NopLogger),
				partition.WithDiscoverPartitionsAttempts(1),
			},
		},
		Want: NewClientWant{
			Error: fmt.Errorf("discover partitions after 1 attempts: %w",
				common.MapKafkaError(topicErr)),
			Mocks: []*mok.Mock{admin.Mock, af.Mock},
		},
	}
}
