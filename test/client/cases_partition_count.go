package client

import (
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/repo-kafka-go/partition"
	"github.com/kapbit/repo-kafka-go/partition/common"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
)

func CasePartitionCountSuccess(t *testing.T) PartitionCountTestCase {
	var (
		name    = "Should return correct partition count"
		admin   = mocks.NewKafkaAdminMock()
		factory = mocks.NewKafkaAdminFactoryMock()
	)

	// Mock factory to return our admin mock
	factory.RegisterCreate(
		func() (partition.KafkaAdmin, error) {
			return admin, nil
		},
	)

	// Mock admin to return metadata with 3 partitions for both topics
	admin.RegisterGetMetadata(func(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error) {
		return &kafka.Metadata{
			Topics: map[string]kafka.TopicMetadata{
				"test-events": {
					Topic: "test-events",
					Partitions: []kafka.PartitionMetadata{
						{ID: 0}, {ID: 1}, {ID: 2},
					},
				},
				"test-checkpoints": {
					Topic: "test-checkpoints",
					Partitions: []kafka.PartitionMetadata{
						{ID: 0}, {ID: 1}, {ID: 2},
					},
				},
			},
		}, nil
	})

	admin.RegisterClose(func() {})

	return PartitionCountTestCase{
		Name: name,
		Setup: PartitionCountSetup{
			AdminFactory: factory,
			NodeID:       "test-node",
			Common: common.Options{
				ServiceBundle:    "test",
				EventsTopic:      "test-events",
				CheckpointsTopic: "test-checkpoints",
			},
			Opts: []partition.SetOption{
				partition.WithLogger(test.NopLogger),
			},
		},
		Want: PartitionCountWant{
			Count: 3,
		},
	}
}

func CasePartitionCountMinimum(t *testing.T) PartitionCountTestCase {
	var (
		name    = "Should return minimum partition count across topics"
		admin   = mocks.NewKafkaAdminMock()
		factory = mocks.NewKafkaAdminFactoryMock()
	)

	// Mock factory to return our admin mock
	factory.RegisterCreate(
		func() (partition.KafkaAdmin, error) {
			return admin, nil
		},
	)

	// Mock admin to return different partition counts
	// Events topic has 5 partitions, checkpoints has 3 - should return minimum (3)
	admin.RegisterGetMetadata(func(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error) {
		return &kafka.Metadata{
			Topics: map[string]kafka.TopicMetadata{
				"test-events": {
					Topic: "test-events",
					Partitions: []kafka.PartitionMetadata{
						{ID: 0}, {ID: 1}, {ID: 2}, {ID: 3}, {ID: 4},
					},
				},
				"test-checkpoints": {
					Topic: "test-checkpoints",
					Partitions: []kafka.PartitionMetadata{
						{ID: 0}, {ID: 1}, {ID: 2},
					},
				},
			},
		}, nil
	})

	admin.RegisterClose(func() {})

	return PartitionCountTestCase{
		Name: name,
		Setup: PartitionCountSetup{
			AdminFactory: factory,
			NodeID:       "test-node",
			Common: common.Options{
				ServiceBundle:    "test",
				EventsTopic:      "test-events",
				CheckpointsTopic: "test-checkpoints",
			},
			Opts: []partition.SetOption{
				partition.WithLogger(test.NopLogger),
			},
		},
		Want: PartitionCountWant{
			Count: 3,
		},
	}
}

func CasePartitionCountRetrySuccess(t *testing.T) PartitionCountTestCase {
	var (
		name     = "Should retry and succeed on third attempt"
		admin    = mocks.NewKafkaAdminMock()
		factory  = mocks.NewKafkaAdminFactoryMock()
		retryErr = kafka.NewError(kafka.ErrTimedOut, "timeout", false)
	)

	// Mock factory to return our admin mock - register 3 times for 3 attempts
	factory.RegisterCreateN(3,
		func() (partition.KafkaAdmin, error) {
			return admin, nil
		},
	)

	// GetMetadata is called once per retry attempt (3 times total)
	// First 2 calls fail with retriable error, 3rd succeeds
	admin.RegisterGetMetadata(
		func(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error) {
			return nil, retryErr
		},
	).RegisterGetMetadata(
		func(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error) {
			return nil, retryErr
		},
	).RegisterGetMetadata(
		func(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error) {
			return &kafka.Metadata{
				Topics: map[string]kafka.TopicMetadata{
					"test-events": {
						Topic: "test-events",
						Partitions: []kafka.PartitionMetadata{
							{ID: 0}, {ID: 1}, {ID: 2},
						},
					},
					"test-checkpoints": {
						Topic: "test-checkpoints",
						Partitions: []kafka.PartitionMetadata{
							{ID: 0}, {ID: 1}, {ID: 2},
						},
					},
				},
			}, nil
		},
	)

	// Register Close 3 times (called after each GetMetadata)
	admin.RegisterCloseN(3, func() {})

	return PartitionCountTestCase{
		Name: name,
		Setup: PartitionCountSetup{
			AdminFactory: factory,
			NodeID:       "test-node",
			Common: common.Options{
				ServiceBundle:    "test",
				EventsTopic:      "test-events",
				CheckpointsTopic: "test-checkpoints",
			},
			Opts: []partition.SetOption{
				partition.WithLogger(test.NopLogger),
				partition.WithDiscoverPartitionsAttempts(3),
			},
		},
		Want: PartitionCountWant{
			Count: 3,
		},
	}
}
