package writeworker

import (
	"fmt"
	"log/slog"
	"time"
)

type Options struct {
	Logger                   *slog.Logger
	RequestChannelSize       int
	BatchSize                int
	BatchLinger              time.Duration
	BatchHandlerCloseTimeout time.Duration
	// // ShutdownTimeout for overall work stoppage
	// ShutdownTimeout time.Duration
	// Backoff intervals for handler recreation
	BatchHandlerRetryInitialInterval time.Duration
	BatchHandlerRetryMaxInterval     time.Duration
}

func DefaultOptions() Options {
	return Options{
		Logger:                   slog.Default(),
		RequestChannelSize:       1000,
		BatchSize:                100,
		BatchLinger:              10 * time.Millisecond,
		BatchHandlerCloseTimeout: 5 * time.Second,

		// ShutdownTimeout:                   10 * time.Second,
		BatchHandlerRetryInitialInterval: 100 * time.Millisecond,
		BatchHandlerRetryMaxInterval:     30 * time.Second,
	}
}

type SetOption func(o *Options)

func Apply(o *Options, opts ...SetOption) error {
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	return o.Validate()
}

func WithLogger(logger *slog.Logger) SetOption {
	return func(o *Options) {
		o.Logger = logger
	}
}

func WithRequestChannelSize(size int) SetOption {
	return func(o *Options) {
		o.RequestChannelSize = size
	}
}

func WithBatchSize(size int) SetOption {
	return func(o *Options) {
		o.BatchSize = size
	}
}

func WithBatchLinger(d time.Duration) SetOption {
	return func(o *Options) {
		o.BatchLinger = d
	}
}

func WithKafkaProducerRetryInitialInterval(d time.Duration) SetOption {
	return func(o *Options) {
		o.BatchHandlerRetryInitialInterval = d
	}
}

func WithKafkaProducerRetryMaxInterval(d time.Duration) SetOption {
	return func(o *Options) {
		o.BatchHandlerRetryMaxInterval = d
	}
}

// func WithShutdownTimeout(d time.Duration) SetOption {
// 	return func(o *Options) {
// 		o.ShutdownTimeout = d
// 	}
// }

func (o Options) Validate() error {
	if o.BatchHandlerRetryInitialInterval <= 0 {
		return fmt.Errorf("KafkaProducerRetryInitialInterval must be positive")
	}
	if o.BatchHandlerRetryMaxInterval < o.BatchHandlerRetryInitialInterval {
		return fmt.Errorf("KafkaProducerRetryMaxInterval (%v) cannot be less than initial (%v)",
			o.BatchHandlerRetryMaxInterval, o.BatchHandlerRetryInitialInterval)
	}
	return nil
}
