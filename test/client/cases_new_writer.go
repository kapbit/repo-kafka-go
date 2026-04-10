package client

import (
	"context"
	"sync"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/repo-kafka-go/partition"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	asserterror "github.com/ymz-ncnk/assert/error"
	assertfatal "github.com/ymz-ncnk/assert/fatal"
	"github.com/ymz-ncnk/mok"
)

func CaseClientNewWriter(t *testing.T) NewWriterTestCase {
	name := "Should successfully create a new writer"

	var (
		admin  = mocks.NewKafkaAdminMock()
		af     = mocks.NewKafkaAdminFactoryMock()
		worker = mocks.NewWorkerMock()
		wf     = mocks.NewWorkerFactoryMock()
		topics = common.DefaultOptions()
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

	wf.RegisterCreate(func(nodeID string, partition int) (wrtr.WriteWorker, error) {
		return worker, nil
	})
	worker.RegisterRun(func(ctx context.Context, wg *sync.WaitGroup) {
		defer wg.Done()
		<-ctx.Done()
	})

	return NewWriterTestCase{
		Name: name,
		Setup: NewWriterSetup{
			NodeID:             "node-0",
			Common:             topics,
			AdminFactory:       af,
			WriteWorkerFactory: wf,
			Opts:               []partition.SetOption{partition.WithLogger(test.NopLogger)},
		},
		Want: NewWriterWant{
			Check: func(t *testing.T, c *partition.Client) {
				w, err := c.NewWriter()
				asserterror.EqualError(t, err, nil)
				assertfatal.Equal(t, w != nil, true, "writer is nil")
				_ = w.Close(t.Context())
			},
			Mocks: []*mok.Mock{admin.Mock, af.Mock, wf.Mock, worker.Mock},
		},
	}
}
