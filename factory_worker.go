package repokafka

import (
	"github.com/kapbit/repo-kafka-go/partition/common"
	wwrkr "github.com/kapbit/repo-kafka-go/partition/write_worker"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
)

// WriteWorkerFactory is a factory for creating write workers.
//
// It implements the wrtr.WriteWorkerFactory interface.
type WriteWorkerFactory struct {
	factory       BatchHandlerFactory
	commonOptions common.Options
	opts          []wwrkr.SetOption
}

func (f WriteWorkerFactory) Create(nodeID string, partition int) (
	wrtr.WriteWorker, error,
) {
	return wwrkr.New(nodeID, partition, f.factory, f.commonOptions, f.opts...)
}
