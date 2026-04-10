package partition

import (
	"context"

	bhdlr "github.com/kapbit/repo-kafka-go/partition/batch_handler"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wwrkr "github.com/kapbit/repo-kafka-go/partition/write_worker"
)

type BatchHandlerFactory struct {
	common  common.Options
	factory bhdlr.KafkaProducerFactory
	opts    []bhdlr.SetOption
}

func (f BatchHandlerFactory) Create(nodeID string, partition int) (wwrkr.BatchHandler, error) {
	txnID := common.TransactionalID(f.common.TransactionalIDPrefix, f.common.ServiceBundle, partition)
	return bhdlr.New(context.Background(), nodeID, partition, txnID, f.common, f.factory, f.opts...)
}
