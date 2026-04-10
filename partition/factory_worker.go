package partition

import (
	"github.com/kapbit/repo-kafka-go/partition/common"
	wwrkr "github.com/kapbit/repo-kafka-go/partition/write_worker"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
)

type WorkerFactory struct {
	factory       BatchHandlerFactory
	commonOptions common.Options
	opts          []wwrkr.SetOption
}

func (f WorkerFactory) Create(nodeID string, partition int) (wrtr.WriteWorker, error) {
	return wwrkr.New(nodeID, partition, f.factory, f.commonOptions, f.opts...)
}
