// Package reader provides an implementation of a log record reader for Kafka.
package reader

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/kapbit-go/codes"
	logstore "github.com/kapbit/repo-go/logstore"
	"github.com/kapbit/repo-kafka-go/partition/common"
)

// Reader implements logstore.Reader for a specific partition of a Kafka-based
// repository.
type Reader struct {
	logger    *slog.Logger
	partition int
	consumer  KafkaConsumer
	common    common.Options
	options   Options
	// Default values
	mapper    common.EventMapper
	chptCodec common.ChptCodec
	// Precomputed fields
	pollTimeoutMs           int
	queryEndOffsetTimeoutMs int
}

// New creates a new Reader instance for the given partition.
func New(nodeID string, partition int, cm common.Options,
	factory KafkaConsumerFactory, opts ...SetOption,
) (
	*Reader, error,
) {
	o := DefaultOptions()
	if err := Apply(&o, opts...); err != nil {
		return nil, err
	}
	consumer, err := factory.Create(nodeID, partition, cm.ServiceBundle)
	if err != nil {
		return nil, fmt.Errorf("create consumer: %w", err)
	}
	return &Reader{
		logger: o.Logger.With("comp", "reader",
			"node-id", nodeID, "partition", partition),
		partition: partition,
		consumer:  consumer,
		common:    cm,
		options:   o,

		mapper:    common.EventMapper{},
		chptCodec: common.ChptCodec{},

		pollTimeoutMs:           int(o.KafkaConsumerPollTimeout.Milliseconds()),
		queryEndOffsetTimeoutMs: int(o.KafkaConsumerQueryWatermarksTimeout.Milliseconds()),
	}, nil
}

func (r *Reader) EventsRange(ctx context.Context, from, to int64,
	callback logstore.LoadEventCallback,
) error {
	if to <= from {
		return nil
	}
	return r.readRange(ctx, r.common.EventsTopic, from, to,
		func(m *kafka.Message) (bool, error) {
			record, err := r.mapper.FromKafka(m)
			if err != nil {
				return false, err
			}
			return callback(int64(m.TopicPartition.Offset), record)
		})
}

func (r *Reader) CheckpointsRange(ctx context.Context, from, to int64,
	callback logstore.LoadCheckpointCallback,
) error {
	if to <= from {
		return nil
	}
	return r.readRange(ctx, r.common.CheckpointsTopic, from, to,
		func(m *kafka.Message) (bool, error) {
			chpt, err := r.chptCodec.Unmarshal(m.Value)
			if err != nil {
				msg := fmt.Sprintf("failed to unmarshal checkpoint at offset %d",
					m.TopicPartition.Offset)
				return false, codes.NewDecodeError("checkpoint", msg, err)
			}
			return callback(int64(m.TopicPartition.Offset), chpt)
		})
}

func (r *Reader) EndOffset(ctx context.Context, logType logstore.LogType) (int64, error) {
	topic := r.logTypeToTopic(logType)
	low, high, err := r.consumer.QueryWatermarkOffsets(topic, int32(r.partition),
		r.queryEndOffsetTimeoutMs)
	if err != nil {
		r.reportWatermarkError(topic, err)
		return -1, common.MapKafkaError(err)
	}
	r.reportWatermarks(topic, low, high)
	return high, nil
}

func (r *Reader) Close(ctx context.Context) error {
	if r.consumer != nil {
		// This uses the 'socket.timeout.ms' defined in Options
		if err := r.consumer.Close(); err != nil {
			r.reportCloseError(err)
			return fmt.Errorf("close kafka consumer: %w", err)
		}
	}
	return nil
}

func (r *Reader) readRange(ctx context.Context, topic string,
	from, to int64, handler func(m *kafka.Message) (bool, error),
) error {
	if to == -1 {
		return nil
	}
	r.reportReadRangeStarted(topic, from, to)

	tp := kafka.TopicPartition{
		Topic:     &topic,
		Partition: int32(r.partition),
		Offset:    kafka.Offset(from),
	}
	err := r.consumer.Assign([]kafka.TopicPartition{tp})
	if err != nil {
		r.reportAssignError(topic, err)
		return common.MapKafkaError(err)
	}
	defer func() {
		if err := r.consumer.Unassign(); err != nil {
			r.reportUnassignError(topic, err)
		}
	}()
	for {
		stop, err := r.readStep(ctx, topic, to, handler)
		if err != nil {
			return err
		}
		if stop {
			r.reportReadRangeStopped(topic)
			return nil
		}
	}
}

func (r *Reader) readStep(ctx context.Context, topic string, to int64,
	handler func(m *kafka.Message) (bool, error),
) (stop bool, err error) {
	kafkaEvent := r.consumer.Poll(r.pollTimeoutMs)
	if ctx.Err() != nil {
		r.reportReadRangeCtxClosed(topic, ctx.Err())
		return false, ctx.Err()
	}

	if kafkaEvent != nil {
		switch e := kafkaEvent.(type) {
		case *kafka.Message:
			stop, err := handler(e)
			if err != nil {
				r.reportHandlerError(topic, int64(e.TopicPartition.Offset), err)
				return false, err
			}
			if stop {
				return true, nil
			}
			if int64(e.TopicPartition.Offset) >= to-1 {
				r.reportReadRangeReachedTarget(topic, int64(e.TopicPartition.Offset))
				return true, nil
			}
		case kafka.Error:
			if !isIgnorableKafkaError(e) {
				r.reportTransportError(topic, e)
				return false, common.MapKafkaError(e)
			}
			r.reportIgnorableError(topic, e)
		}
	}

	// Check if target offset reached using consumer position.
	pos, _ := r.consumer.Position([]kafka.TopicPartition{{
		Topic:     &topic,
		Partition: int32(r.partition),
	}})
	if len(pos) > 0 && int64(pos[0].Offset) >= to {
		r.reportReadRangeReachedTarget(topic, int64(pos[0].Offset))
		return true, nil
	}
	return false, nil
}

func (r *Reader) logTypeToTopic(logType logstore.LogType) string {
	switch logType {
	case logstore.LogTypeEvent:
		return r.common.EventsTopic
	case logstore.LogTypeCheckpoint:
		return r.common.CheckpointsTopic
	default:
		panic(fmt.Sprintf("unhandled log type %d", logType))
	}
}

func (r *Reader) reportWatermarkError(topic string, err error) {
	r.logger.Error("watermark query failed", "topic", topic, "error", err)
}

func (r *Reader) reportWatermarks(topic string, low, high int64) {
	r.logger.Debug("watermarks queried", "topic", topic, "low", low, "high", high)
}

func (r *Reader) reportCloseError(err error) {
	r.logger.Error("failed to close consumer", "error", err)
}

func (r *Reader) reportReadRangeStarted(topic string, from, to int64) {
	r.logger.Debug("read range started",
		"topic", topic, "from_offset", from, "to_offset", to)
}

func (r *Reader) reportAssignError(topic string, err error) {
	r.logger.Error("failed to assign partition", "topic", topic, "error", err)
}

func (r *Reader) reportUnassignError(topic string, err error) {
	r.logger.Warn("partition unassign failed", "topic", topic, "error", err)
}

func (r *Reader) reportReadRangeCtxClosed(topic string, err error) {
	r.logger.Debug("read range stopped",
		"topic", topic, "reason", "context_closed", "error", err)
}

func (r *Reader) reportHandlerError(topic string, offset int64, err error) {
	r.logger.Error("handler error",
		"topic", topic, "offset", offset, "error", err)
}

func (r *Reader) reportReadRangeStopped(topic string) {
	r.logger.Debug("read range stopped", "topic", topic, "reason", "handler_requested")
}

func (r *Reader) reportReadRangeReachedTarget(topic string, offset int64) {
	r.logger.Debug("read range stopped",
		"topic", topic, "reason", "target_reached", "current_offset", offset)
}

func (r *Reader) reportIgnorableError(topic string, e kafka.Error) {
	r.logger.Debug("ignorable kafka error",
		"topic", topic, "code", e.Code(), "message", e.String())
}

func (r *Reader) reportTransportError(topic string, e kafka.Error) {
	r.logger.Error("consumer transport error",
		"topic", topic,
		"code", e.Code(),
		"message", e.String(),
		"fatal", e.IsFatal())
}

func isIgnorableKafkaError(e kafka.Error) bool {
	code := e.Code()
	return code == kafka.ErrTimedOut ||
		code == kafka.ErrPartitionEOF ||
		code == kafka.ErrIntr
}
