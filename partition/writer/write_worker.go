package writer

import (
	"context"
	"sync"
)

type WriteWorker interface {
	Run(ctx context.Context, wg *sync.WaitGroup)
	Err() error
	RequestCh() chan<- WriteRequest
}
