package writer

import (
	"context"
	"sync"
)

// WriteWorker represents a worker responsible for processing write requests
// for a single partition.
type WriteWorker interface {
	Run(ctx context.Context, wg *sync.WaitGroup)
	Err() error
	RequestCh() chan<- WriteRequest
}

// WriteWorkerFactory is a factory for creating WriteWorker instances.
type WriteWorkerFactory interface {
	Create(nodeID string, partition int) (WriteWorker, error)
}
