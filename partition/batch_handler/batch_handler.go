// Package batchhandler provides an implementation of a batch processor that
// uses Kafka transactions to ensure atomic writes.
package batchhandler

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	evs "github.com/kapbit/kapbit-go/event/store"
	"github.com/kapbit/kapbit-go/support"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
)

// BatchHandler processes batches of write requests using Kafka transactions.
type BatchHandler struct {
	logger    *slog.Logger
	partition int
	producer  KafkaProducer
	common    common.Options
	options   Options
	chptCodec common.ChptCodec
	mapper    common.EventMapper
	// Throttling state for reporting
	throttler *support.Throttler[string]
	txActive  atomic.Bool
}

// New creates a new BatchHandler instance.
func New(ctx context.Context, nodeID string, partition int, txnID string,
	cm common.Options, factory KafkaProducerFactory,
	opts ...SetOption,
) (handler *BatchHandler, err error) {
	o := DefaultOptions()
	if err := Apply(&o, opts...); err != nil {
		return nil, err
	}
	producer, err := factory.Create(txnID)
	if err != nil {
		return
	}
	handler = &BatchHandler{
		logger: o.Logger.With("comp", "batch-handler",
			"node-id", nodeID, "partition", partition, "txn-id", txnID),
		partition: partition,
		producer:  producer,
		common:    cm,
		options:   o,
		throttler: support.NewThrottler[string](support.DefaultThrottleInterval),
	}
	err = handler.initTransactions(ctx)
	if err != nil {
		producer.Close()
	}
	return
}

// HandleBatch processes a batch of write requests within a single Kafka transaction.
func (h *BatchHandler) HandleBatch(ctx context.Context, batch []wrtr.WriteRequest) (
	err error,
) {
	// Initialize the transaction on the broker
	if err := h.producer.BeginTransaction(); err != nil {
		err = common.MapKafkaError(err)
		h.notifyError(batch, -1, err)
		return err
	}
	h.txActive.Store(true)
	// Async Dispatch: Send all messages
	if index, err := h.dispatchBatch(batch); err != nil {
		err = common.MapKafkaError(err)
		h.notifyError(batch, index, err)
		return err
	}
	// Sync Collection: Wait for broker acknowledgments
	results, reqIndex, err := h.collectResults(ctx, len(batch))
	if err != nil {
		h.notifyError(batch, reqIndex, err)
		return err
	}
	if err := h.producer.CommitTransaction(ctx); err != nil {
		err = common.MapKafkaError(err)
		h.notifyError(batch, -1, err)
		return err
	}
	h.txActive.Store(false)
	// Success: Notify callers
	for i, req := range batch {
		h.mustNotify(req, results[i])
	}
	return nil
}

// Close releases the underlying Kafka producer resources.
func (h *BatchHandler) Close(ctx context.Context) error {
	if h.txActive.Load() {
		_ = h.producer.AbortTransaction(ctx)
		h.txActive.Store(false)
	}
	unflushed := h.producer.Flush(h.getFlushTimeout(ctx))
	h.producer.Close()

	if unflushed > 0 {
		err := fmt.Errorf("closed with %d messages still in queue", unflushed)
		h.logger.WarnContext(ctx, "producer closed with outstanding messages",
			"error", err)
		return err
	}

	h.logger.InfoContext(ctx, "batch handler closed")
	return nil
}

func (h *BatchHandler) initTransactions(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		default:
			err := h.producer.InitTransactions(ctx)
			if err != nil {

				if !h.retriableError(err) {
					return fmt.Errorf("fatal producer init error: %w", common.MapKafkaError(err))
				}

				h.reportInitTransactionsRetry(err)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(1 * time.Second):
					continue
				}
			}
			return nil
		}
	}
}

func (h *BatchHandler) dispatchBatch(batch []wrtr.WriteRequest) (
	index int, err error,
) {
	index = -1
	for i, req := range batch {
		switch req.Kind {

		case wrtr.OpKindEvent:
			err = h.writeEvent(i, req)

		case wrtr.OpKindCheckpoint:
			err = h.writeCheckpoint(i, req)

		case wrtr.OpKindUndefined:
			h.reportUndefinedOperationKind(req.Kind)
			panic(fmt.Sprintf("KAPBIT INTERNAL BUG: undefined operation kind: %v",
				req.Kind))

		default:
			h.reportUnsupportedOperationKind(req.Kind)
			panic(fmt.Sprintf("KAPBIT INTERNAL BUG: unsupported operation kind: %v",
				req.Kind))
		}
		if err != nil {
			return i, err
		}
	}
	return -1, nil
}

func (h *BatchHandler) collectResults(ctx context.Context, count int) (
	results []wrtr.WriteResult, reqIndex int, err error,
) {
	events := h.producer.Events()
	results = make([]wrtr.WriteResult, count)

	for i := 0; i < count; {
		select {
		case <-ctx.Done():
			return nil, -1, ctx.Err()

		case kafkaEvent := <-events:
			result, index, err := h.kafkaEventToResult(kafkaEvent)
			if err != nil {
				return nil, -1, err
			}
			// Ignore events that are not related to the current batch.
			if index == -1 {
				continue
			}
			if result.Error != nil {
				return nil, index, result.Error
			}
			results[index] = result
			i++
		}
	}
	return
}

func (h *BatchHandler) writeEvent(index int, req wrtr.WriteRequest) error {
	var (
		event    = req.Data.(evs.EventRecord)
		kafkaMsg = h.mapper.ToKafka(event)
	)
	kafkaMsg.TopicPartition = kafka.TopicPartition{
		Topic:     &h.common.EventsTopic,
		Partition: int32(h.partition),
	}
	// We tag it so we can find it in the Events() channel.
	kafkaMsg.Opaque = index
	return h.producer.Produce(kafkaMsg, nil)
}

func (h *BatchHandler) writeCheckpoint(index int, req wrtr.WriteRequest) error {
	var (
		chpt     = req.Data.(int64)
		kafkaMsg = &kafka.Message{
			Value: h.chptCodec.Marshal(chpt),
		}
	)
	kafkaMsg.TopicPartition = kafka.TopicPartition{
		Topic:     &h.common.CheckpointsTopic,
		Partition: int32(h.partition),
	}
	// We tag it so we can find it in the Events() channel.
	kafkaMsg.Opaque = index
	return h.producer.Produce(kafkaMsg, nil)
}

func (h *BatchHandler) kafkaEventToResult(kafkaEvent kafka.Event) (
	result wrtr.WriteResult,
	index int, err error,
) {
	switch ev := kafkaEvent.(type) {
	case *kafka.Message:
		return wrtr.WriteResult{
			Offset: int64(ev.TopicPartition.Offset),
			Error:  common.MapKafkaError(ev.TopicPartition.Error),
		}, ev.Opaque.(int), nil

	case kafka.Error:
		// In a case of a fenced error IsFatal() returns true.
		if ev.IsFatal() {
			return wrtr.WriteResult{}, -1, common.MapKafkaError(ev)
		}
		// In a case of a not fatal error we can continue.
		h.reportNonFatalError(ev)
		return wrtr.WriteResult{}, -1, nil

	default:
		return wrtr.WriteResult{}, -1, nil
	}
}

func (h *BatchHandler) notifyError(batch []wrtr.WriteRequest, reqIndex int, err error) {
	if reqIndex != -1 {
		req := batch[reqIndex]
		h.mustNotify(req, wrtr.WriteResult{Error: err})

		remaining := exclude(batch, reqIndex)
		h.mustNotifyBatch(remaining,
			wrtr.WriteResult{Error: ErrTransactionFailed})
		return
	}
	h.mustNotifyBatch(batch, wrtr.WriteResult{Error: err})
}

func (h *BatchHandler) mustNotify(req wrtr.WriteRequest, result wrtr.WriteResult) {
	select {
	case req.ResultCh <- result:
	default:
		h.reportResultChannelFull()
		panic("KAPBIT INTERNAL BUG: result channel full")
	}
}

func (h *BatchHandler) mustNotifyBatch(batch []wrtr.WriteRequest, result wrtr.WriteResult) {
	for _, req := range batch {
		h.mustNotify(req, result)
	}
}

func (h *BatchHandler) getFlushTimeout(ctx context.Context) int {
	timeout := 0 * time.Millisecond
	if deadline, ok := ctx.Deadline(); ok {
		timeout = max(0, time.Until(deadline))
	}
	return int(timeout.Milliseconds())
}

func (h *BatchHandler) retriableError(err error) bool {
	kafkaErr, ok := err.(kafka.Error)
	return ok && (kafkaErr.Code() == kafka.ErrCoordinatorLoadInProgress ||
		kafkaErr.Code() == kafka.ErrTimedOut)
}

func (h *BatchHandler) reportInitTransactionsRetry(err error) {
	if h.throttler.ShouldThrottle(err.Error()) {
		h.logger.Debug("initialization retrying", "error", err)
		return
	}
	h.logger.Warn("initialization retrying", "error", err)
}

func (h *BatchHandler) reportResultChannelFull() {
	h.logger.Error("internal bug: result channel full")
}

func (h *BatchHandler) reportNonFatalError(err error) {
	h.logger.Debug("non-fatal kafka error", "error", err)
}

func (h *BatchHandler) reportUndefinedOperationKind(kind wrtr.OpKind) {
	h.logger.Error("KAPBIT INTERNAL BUG: undefined operation kind", "kind", kind)
}

func (h *BatchHandler) reportUnsupportedOperationKind(kind wrtr.OpKind) {
	h.logger.Error("KAPBIT INTERNAL BUG: unsupported operation kind", "kind", kind)
}

func exclude[T any](sl []T, index int) []T {
	nsl := make([]T, 0, len(sl)-1)
	nsl = append(nsl, sl[:index]...)
	nsl = append(nsl, sl[index+1:]...)
	return nsl
}
