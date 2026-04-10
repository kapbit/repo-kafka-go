// Package writeworker provides a worker implementation that manages write
// operations for a specific partition.
package writeworker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/cenkalti/backoff"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/kapbit-go"
	"github.com/kapbit/kapbit-go/support"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
)

// WriteWorker is a write worker for a single partition.
//
// In a loop it fills the batch with requests from the RequestCh and handles it
// with the batch handler.
//
// The last one could stop working at any moment for any reason. In this period
// the worker notifies incoming requests with "storage disconnected ..." error,
// while trying to recreate a handler.
//
// So there are next phases:
// 1. Fill the batch.
// 2. Handle the batch.
// 3. Hanlder recreation on batch handling error.
//
// If during one of these operations the context will be closed, or the handler
// will receive a fenced error the worker will stop.
//
// The state of the worker could be monitored with the Err() method.
type WriteWorker struct {
	logger        *slog.Logger
	nodeID        string
	partition     int
	txnID         string
	factory       BatchHandlerFactory
	reqCh         chan wrtr.WriteRequest
	commonOptions common.Options
	options       Options
	mu            sync.RWMutex
	err           error
	// Throttling state for reporting
	throttler *support.Throttler[string]
}

func New(nodeID string, partition int, factory BatchHandlerFactory,
	commonOptions common.Options,
	opts ...SetOption,
) (*WriteWorker, error) {
	o := DefaultOptions()
	if err := Apply(&o, opts...); err != nil {
		return nil, err
	}
	var (
		txnlID = common.TransactionalID(commonOptions.TransactionalIDPrefix,
			commonOptions.ServiceBundle, partition)
		worker = &WriteWorker{
			logger: o.Logger.With("comp", "worker",
				"node-id", nodeID, "partition", partition, "txnl-id", txnlID),
			nodeID:        nodeID,
			partition:     partition,
			txnID:         txnlID,
			factory:       factory,
			reqCh:         make(chan wrtr.WriteRequest, o.RequestChannelSize),
			commonOptions: commonOptions,
			options:       o,
			throttler:     support.NewThrottler[string](support.DefaultThrottleInterval),
		}
	)
	worker.setErr(wrtr.NewPartitionConnectionNotReady(partition))
	return worker, nil
}

func (w *WriteWorker) Run(ctx context.Context, wg *sync.WaitGroup) {
	var (
		handler BatchHandler
		err     error
	)
	defer wg.Done()
	w.reportStarting()

	defer func() {
		// The error here is a ctx done or codes.PersistenceError.
		w.setErr(err)
		w.reportStopping(err)
		if handler != nil {
			if closeErr := w.closeHandler(handler); closeErr != nil {
				w.reportHandlerCloseError(closeErr)
			}
		}
		w.reportStopped()
	}()

	handler, err = w.makeHandler(ctx)
	if err != nil {
		return
	}
	w.setErr(nil)
	w.reportReady()

	// The process will stop only on ctx done or feneced error, for any other
	// error the handler will be recreated.
	//
	for {
		// 1. Fill batch
		var batch []wrtr.WriteRequest
		batch, err = w.fillBatch(ctx)
		if err != nil {
			if w.shouldStop(err) { // err here  could be ctx done only
				return
			}
			w.reportUnexpectedError(err)
			panic(fmt.Sprintf("KAPBIT INTERNAL BUG: unexpected error %v", err))
		}

		// 2. Handle batch
		start := time.Now()
		err = w.handleBatch(ctx, batch, handler)
		if err != nil {
			if w.shouldStop(err) {
				return
			}
			w.setErr(wrtr.NewPartitionConnectionNotReady(w.partition))

			// 3. Recreate batch handler
			w.reportRecreatingHandler(err)
			handler, err = w.recreateHandler(ctx, handler)
			if err != nil {
				if w.shouldStop(err) {
					return
				}
				panic(fmt.Sprintf("KAPBIT INTERNAL BUG: unexpected error %v", err))
			}
			w.setErr(nil)
			continue
		}
		w.reportBatchSuccess(len(batch), time.Since(start))
	}
}

func (w *WriteWorker) RequestCh() chan<- wrtr.WriteRequest {
	return w.reqCh
}

// Err returns the current error.
//
// It could be repo.ErrClosed, codes.PersistenceError or
// wrtr.NewPartitionConnectionNotReady().
func (w *WriteWorker) Err() error {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.err
}

func (w *WriteWorker) fillBatch(ctx context.Context) ([]wrtr.WriteRequest, error) {
	batch := make([]wrtr.WriteRequest, 0, w.options.BatchSize)

	select {
	case <-ctx.Done():
		return nil, ctx.Err()

	case req, ok := <-w.reqCh:
		if !ok {
			w.reportRequestChannelClosed()
			panic("KAPBIT INTERNAL BUG: request channel closed")
		}
		batch = append(batch, req)
	}

	// Linger: Wait a tiny bit for more messages to maximize batch throughput.
	linger := time.NewTimer(w.options.BatchLinger)
	defer linger.Stop()

	for len(batch) < w.options.BatchSize {
		select {
		case <-ctx.Done():
			return batch, nil

		case req, ok := <-w.reqCh:
			if !ok {
				w.reportRequestChannelClosed()
				panic("KAPBIT INTERNAL BUG: request channel closed")
			}
			batch = append(batch, req)

		case <-linger.C:
			return batch, nil
		}
	}
	return batch, nil
}

func (w *WriteWorker) handleBatch(ctx context.Context, batch []wrtr.WriteRequest,
	handler BatchHandler,
) (err error) {
	return handler.HandleBatch(ctx, batch) // err here == fatal or result.Error
}

func (w *WriteWorker) recreateHandler(ctx context.Context,
	oldHandler BatchHandler,
) (BatchHandler, error) {
	if err := w.closeHandler(oldHandler); err != nil {
		w.reportHandlerCloseError(err)
	}
	return w.makeHandler(ctx)
}

func (w *WriteWorker) makeHandler(ctx context.Context) (BatchHandler, error) {
	expBackoff := backoff.NewExponentialBackOff()
	expBackoff.InitialInterval = w.options.BatchHandlerRetryInitialInterval
	expBackoff.MaxInterval = w.options.BatchHandlerRetryMaxInterval
	expBackoff.MaxElapsedTime = 0
	expBackoff.Reset()

	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		handler, err := w.factory.Create(w.nodeID, w.partition)
		if err == nil {
			return handler, nil
		}
		err = common.MapKafkaError(err)
		if kapbit.IsFencedError(err) || isConfigError(err) {
			return nil, err
		}

		nextWait := expBackoff.NextBackOff()
		w.reportProducerBackoff(err, nextWait)

		if err := w.backoffWait(ctx, nextWait, err); err != nil {
			// err could be ctx done only
			return nil, err
		}
	}
}

func (w *WriteWorker) backoffWait(ctx context.Context, delay time.Duration,
	lastErr error,
) error {
	retryTimer := time.NewTimer(delay)
	defer retryTimer.Stop()

	failedCount := 0
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case req := <-w.reqCh:
			failedCount++
			req.ResultCh <- wrtr.WriteResult{
				Error: NewStorageDisconnectedError(lastErr),
			}

		case <-retryTimer.C:
			w.reportBackoffComplete(failedCount)
			return nil
		}
	}
}

func (w *WriteWorker) setErr(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.err = err
}

func (w *WriteWorker) shouldStop(err error) bool {
	return err == context.Canceled || err == context.DeadlineExceeded ||
		kapbit.IsFencedError(err)
}

func (w *WriteWorker) closeHandler(handler BatchHandler) (err error) {
	if handler != nil {
		ctx, cancel := context.WithTimeout(context.Background(),
			w.options.BatchHandlerCloseTimeout)
		defer cancel()

		return handler.Close(ctx)
	}
	return nil
}

func (w *WriteWorker) reportStarting() {
	w.logger.Info("write worker starting", "transactional_id", w.txnID)
}

func (w *WriteWorker) reportReady() {
	w.logger.Info("write worker ready")
}

func (w *WriteWorker) reportStopping(cause error) {
	w.logger.Info("write worker shutting down", "reason", cause)
}

func (w *WriteWorker) reportStopped() {
	w.logger.Info("write worker stopped")
}

func (w *WriteWorker) reportRequestChannelClosed() {
	w.logger.Error("INTERNAL BUG: request channel unexpectedly closed")
}

func (w *WriteWorker) reportUnexpectedError(err error) {
	w.logger.Error("unexpected error", "error", err)
}

func (w *WriteWorker) reportHandlerCloseError(err error) {
	w.logger.Error("batch handler close failed, proceeding", "error", err)
}

func (w *WriteWorker) reportRecreatingHandler(cause error) {
	if w.throttler.ShouldThrottle(cause.Error()) {
		w.logger.Debug("batch handler recreating", "error", cause)
		return
	}
	w.logger.Info("batch handler recreating", "error", cause)
}

func (w *WriteWorker) reportBatchSuccess(size int, duration time.Duration) {
	w.logger.Debug("batch committed",
		"size", size,
		"duration_ms", duration.Milliseconds())
}

func (w *WriteWorker) reportProducerBackoff(err error, nextWait time.Duration) {
	if w.throttler.ShouldThrottle(err.Error()) {
		w.logger.Debug("batch handler init failed, entering backoff",
			"error", err,
			"retry_delay", nextWait.String(),
			"status", "rejecting_new_requests")
		return
	}
	w.logger.Warn("batch handler init failed, entering backoff",
		"error", err,
		"retry_delay", nextWait.String(),
		"status", "rejecting_new_requests")
}

func (w *WriteWorker) reportBackoffComplete(failedCount int) {
	if failedCount > 0 {
		w.logger.Info("backoff complete, retrying connection",
			"failed_requests", failedCount)
	}
}

func isConfigError(err error) bool {
	if err == nil {
		return false
	}
	// Structured check using Confluent Kafka error codes
	var kErr kafka.Error
	if errors.As(err, &kErr) {
		switch kErr.Code() {
		case kafka.ErrInvalidArg, kafka.ErrInvalidConfig:
			return true
		}
	}
	// Fallback: String matching for standard/wrapped errors
	msg := err.Error()
	// These strings are typical of librdkafka configuration failures
	return strings.Contains(msg, "Invalid value") ||
		strings.Contains(msg, "Configuration property") ||
		strings.Contains(msg, "No such configuration property") ||
		strings.Contains(msg, "is not a valid")
}
