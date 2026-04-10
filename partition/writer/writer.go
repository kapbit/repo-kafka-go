// Package writer provides a high-level API for writing data to a partitioned
// repository.
package writer

import (
	"context"
	"log/slog"
	"sync"

	evs "github.com/kapbit/kapbit-go/event/store"
	"github.com/kapbit/kapbit-go/support"
	"github.com/kapbit/repo-go"
	"github.com/kapbit/repo-kafka-go/partition/common"
)

// Writer manages a collection of partition workers for writing events and
// checkpoints.
type Writer struct {
	ctx       context.Context
	cancel    context.CancelFunc
	logger    *slog.Logger
	options   Options
	workers   []WriteWorker
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeDone chan struct{}
	// Throttling state for reporting
	throttler *support.Throttler[int]
}

// New creates a new Writer and initializes its partition workers.
func New(nodeID string, cm common.Options, partitionCount int,
	factory WriteWorkerFactory, opts ...SetOption,
) (*Writer, error) {
	o := DefaultOptions()
	Apply(&o, opts...)

	var (
		ctx, cancel = context.WithCancel(context.Background())
		writer      = &Writer{
			ctx:    ctx,
			cancel: cancel,
			logger: o.Logger.With("comp", "writer",
				"node-id", nodeID, "partition_count", partitionCount),
			options:   o,
			workers:   make([]WriteWorker, partitionCount),
			closeDone: make(chan struct{}),
			throttler: support.NewThrottler[int](support.DefaultThrottleInterval),
		}
	)
	writer.reportWriterStarting(partitionCount)
	for i := range partitionCount {
		worker, err := factory.Create(nodeID, i)
		if err != nil {
			cancel()
			writer.wg.Wait() // Wait for already started workers to finish
			return nil, NewCreateWorkerError(i, err)
		}
		writer.workers[i] = worker
		writer.wg.Add(1)
		go writer.workers[i].Run(ctx, &writer.wg)
	}
	return writer, nil
}

// WriteEvent enqueues an event record for the specified partition.
func (w *Writer) WriteEvent(ctx context.Context, partition int,
	record evs.EventRecord,
) (offset int64, err error) {
	req := WriteRequest{
		Kind:     OpKindEvent,
		Data:     record,
		ResultCh: make(chan WriteResult, 1),
	}
	return w.write(ctx, partition, req)
}

// WriteCheckpoint enqueues a checkpoint for the specified partition.
func (w *Writer) WriteCheckpoint(ctx context.Context, partition int,
	chpt int64,
) (err error) {
	req := WriteRequest{
		Kind:     OpKindCheckpoint,
		Data:     chpt,
		ResultCh: make(chan WriteResult, 1),
	}
	_, err = w.write(ctx, partition, req)
	return
}

// Ready returns true if the worker for the given partition is initialized and healthy.
func (w *Writer) Ready(partition int) bool {
	if partition < 0 || partition >= len(w.workers) {
		return false
	}
	return w.workers[partition].Err() == nil
}

// Close stops all workers and releases resources.
func (w *Writer) Close(ctx context.Context) error {
	w.closeOnce.Do(
		func() {
			w.reportWriterStopping()
			w.cancel()

			go func() {
				w.wg.Wait()
				w.reportWriterStopped()
				close(w.closeDone)
			}()
		},
	)

	select {
	case <-w.closeDone:
		return nil
	case <-ctx.Done():
		w.reportWriterShutdownTimedOut(ctx.Err())
		return NewCloseInterruptedError(ctx.Err())
	}
}

func (w *Writer) write(ctx context.Context, partition int, req WriteRequest) (
	offset int64, err error,
) {
	if partition < 0 || partition >= len(w.workers) {
		w.reportInvalidPartitionWrite(partition)
		return -1, NewInvalidPartition(partition, len(w.workers))
	}
	if ctx.Err() != nil {
		return -1, ctx.Err()
	}
	if w.ctx.Err() != nil {
		return -1, repo.ErrClosed
	}

	worker := w.workers[partition]
	if err := worker.Err(); err != nil {
		w.reportWorkerNotReady(partition, err)
		return -1, err
	}

	if err := w.enqueueRequest(ctx, partition, worker, req); err != nil {
		return -1, err
	}

	select {
	case <-ctx.Done():
		return -1, ctx.Err()
	case <-w.ctx.Done():
		return -1, repo.ErrClosed
	case result := <-req.ResultCh:
		return result.Offset, result.Error
	}
}

func (w *Writer) enqueueRequest(ctx context.Context, partition int,
	worker WriteWorker, req WriteRequest,
) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-w.ctx.Done():
		return repo.ErrClosed
	case worker.RequestCh() <- req:
		return nil
	default:
		// This triggers if the worker's WriteChannelSize is reached.
		// Useful for detecting performance bottlenecks.
		w.reportBackpressure(partition)

		// Fallback to blocking select
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w.ctx.Done():
			return repo.ErrClosed
		case worker.RequestCh() <- req:
			return nil
		}
	}
}

func (w *Writer) reportWriterStarting(count int) {
	w.logger.Info("writer starting", "workers", count)
}

func (w *Writer) reportWriterStopping() {
	w.logger.Info("writer stopping")
}

func (w *Writer) reportWriterStopped() {
	w.logger.Info("writer stopped")
}

func (w *Writer) reportWriterShutdownTimedOut(err error) {
	w.logger.Error("shutdown timed out", "error", err)
}

func (w *Writer) reportInvalidPartitionWrite(partition int) {
	w.logger.Error("invalid partition write", "partition", partition)
}

func (w *Writer) reportBackpressure(partition int) {
	if w.throttler.ShouldThrottle(partition) {
		return
	}
	w.logger.Warn("backpressure detected", "partition", partition)
}

func (w *Writer) reportWorkerNotReady(partition int, err error) {
	if w.throttler.ShouldThrottle(partition) {
		return
	}
	w.logger.Warn("partition connection not ready", "partition", partition,
		"err", err)
}
