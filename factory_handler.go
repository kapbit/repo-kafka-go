package repokafka

import (
	"context"

	txnlh "github.com/kapbit/repo-kafka-go/partition/batch_handler"
	"github.com/kapbit/repo-kafka-go/partition/common"
	bwrkr "github.com/kapbit/repo-kafka-go/partition/write_worker"
)

type BatchHandlerFactory struct {
	factory       txnlh.KafkaProducerFactory
	commonOptions common.Options
	opts          []txnlh.SetOption
}

func (f BatchHandlerFactory) Create(nodeID string, partition int) (
	bwrkr.BatchHandler, error,
) {
	txnID := common.TransactionalID(
		f.commonOptions.TransactionalIDPrefix,
		f.commonOptions.ServiceBundle,
		partition,
	)
	return txnlh.New(context.Background(), nodeID, partition, txnID,
		f.commonOptions,
		f.factory,
		f.opts...,
	)
}
