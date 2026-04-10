package reader

import (
	"fmt"
	"log/slog"
	"time"
)

type Options struct {
	Logger                              *slog.Logger
	KafkaConsumerPollTimeout            time.Duration
	KafkaConsumerQueryWatermarksTimeout time.Duration
}

func DefaultOptions() Options {
	return Options{
		Logger:                              slog.Default(),
		KafkaConsumerPollTimeout:            1 * time.Second,
		KafkaConsumerQueryWatermarksTimeout: 10 * time.Second,
	}
}

type SetOption func(opts *Options)

func Apply(o *Options, options ...SetOption) error {
	for _, opt := range options {
		if opt != nil {
			opt(o)
		}
	}
	return o.Validate()
}

func WithLogger(logger *slog.Logger) SetOption {
	return func(opts *Options) {
		opts.Logger = logger
	}
}

func WithKafkaConsumerPollTimeout(timeout time.Duration) SetOption {
	return func(opts *Options) {
		opts.KafkaConsumerPollTimeout = timeout
	}
}

func WithKafkaConsumerQueryWatermarksTimeout(timeout time.Duration) SetOption {
	return func(opts *Options) {
		opts.KafkaConsumerQueryWatermarksTimeout = timeout
	}
}

func (o Options) Validate() error {
	if o.KafkaConsumerPollTimeout <= 0 {
		return fmt.Errorf("PollTimeout must be a positive duration, got %v",
			o.KafkaConsumerPollTimeout)
	}
	if o.KafkaConsumerQueryWatermarksTimeout <= 0 {
		return fmt.Errorf("QueryEndOffsetTimeout must be a positive duration, got %v",
			o.KafkaConsumerQueryWatermarksTimeout)
	}
	return nil
}
