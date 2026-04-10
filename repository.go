// Package repokafka provides a Kafka-based backend for the repo.Repository.
package repokafka

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/kapbit/kapbit-go/support/log"
	"github.com/kapbit/repo-go"
	prtn "github.com/kapbit/repo-kafka-go/partition"
	bhdlr "github.com/kapbit/repo-kafka-go/partition/batch_handler"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wwrk "github.com/kapbit/repo-kafka-go/partition/write_worker"
)

// New creates a new Kafka-backed repository.
func New(ctx context.Context, opts ...SetOption) (
	*repo.Repository, error,
) {
	o := DefaultOptions()
	if err := Apply(&o, opts...); err != nil {
		return nil, err
	}
	co := common.DefaultOptions()
	if err := common.Apply(&co, o.Common...); err != nil {
		return nil, fmt.Errorf("apply common options: %w", err)
	}
	var (
		logger = slog.New(log.NewUniqueHandler(o.Logger.Handler())).
			With("app", "kapbit", "mod", "repo-kafka-go", "node-id", o.NodeID)
		adminFactory    = KafkaAdminFactory{ConfigMap: o.KafkaAdminConfigMap}
		consumerFactory = KafkaConsumerFactory{ConfigMap: o.KafkaConsumerConfigMap}
		handlerFactory  = BatchHandlerFactory{
			factory:       KafkaProducerFactory{ConfigMap: o.KafkaProducerConfigMap},
			commonOptions: co,
			opts:          makeOptions(logger, bhdlr.WithLogger, o.BatchHandler),
		}
		workerFactory = WriteWorkerFactory{
			factory:       handlerFactory,
			commonOptions: co,
			opts:          makeOptions(logger, wwrk.WithLogger, o.WriteWorker),
		}
	)
	client, err := prtn.NewClient(o.NodeID, adminFactory, workerFactory,
		consumerFactory,
		co,
		makeOptions(logger, prtn.WithLogger, o.Client)...,
	)
	if err != nil {
		return nil, fmt.Errorf("init partition client: %w", err)
	}
	return repo.New(ctx, client, makeOptions(logger, repo.WithLogger, o.Repo)...)
}

func makeOptions[T any](logger *slog.Logger, withLogger func(*slog.Logger) T,
	opts []T,
) []T {
	return append([]T{withLogger(logger)}, opts...)
}
