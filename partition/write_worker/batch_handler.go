package writeworker

import (
	"context"

	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
)

// BatchHandler represents an object that can process a batch of write requests.
type BatchHandler interface {
	HandleBatch(ctx context.Context, batch []wrtr.WriteRequest) error
	Close(ctx context.Context) error
}

// BatchHandlerFactory is a factory for creating BatchHandler instances.
type BatchHandlerFactory interface {
	Create(nodeID string, partition int) (BatchHandler, error)
}
