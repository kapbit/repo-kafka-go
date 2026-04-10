package writeworker

import (
	"context"

	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
)

type BatchHandler interface {
	HandleBatch(ctx context.Context, batch []wrtr.WriteRequest) error
	Close(ctx context.Context) error
}

type BatchHandlerFactory interface {
	Create(nodeID string, partition int) (BatchHandler, error)
}
