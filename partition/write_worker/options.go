package writeworker

import (
	"fmt"
	"log/slog"
	"time"
)

// Options represents the configuration for a WriteWorker.
type Options struct {
	Logger                           *slog.Logger
	RequestChannelSize               int
	BatchSize                        int
	BatchLinger                      time.Duration
	BatchHandlerCloseTimeout         time.Duration
	BatchHandlerRetryInitialInterval time.Duration
	BatchHandlerRetryMaxInterval     time.Duration
}

// Validate validates the Options.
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

// DefaultOptions returns the default Options.
func DefaultOptions() Options {
	return Options{
		Logger:                   slog.Default(),
		RequestChannelSize:       1000,
		BatchSize:                100,
		BatchLinger:              10 * time.Millisecond,
		BatchHandlerCloseTimeout: 5 * time.Second,

		BatchHandlerRetryInitialInterval: 100 * time.Millisecond,
		BatchHandlerRetryMaxInterval:     30 * time.Second,
	}
}

// SetOption is a function that sets an option on the Options struct.
type SetOption func(o *Options)

// Apply applies the given options to the Options struct and validates it.
func Apply(o *Options, opts ...SetOption) error {
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	return o.Validate()
}

// WithLogger sets the Logger option.
func WithLogger(logger *slog.Logger) SetOption {
	return func(o *Options) {
		o.Logger = logger
	}
}

// WithRequestChannelSize sets the RequestChannelSize option.
func WithRequestChannelSize(size int) SetOption {
	return func(o *Options) {
		o.RequestChannelSize = size
	}
}

// WithBatchSize sets the BatchSize option.
func WithBatchSize(size int) SetOption {
	return func(o *Options) {
		o.BatchSize = size
	}
}

// WithBatchLinger sets the BatchLinger option.
func WithBatchLinger(d time.Duration) SetOption {
	return func(o *Options) {
		o.BatchLinger = d
	}
}

// WithKafkaProducerRetryInitialInterval sets the BatchHandlerRetryInitialInterval option.
func WithKafkaProducerRetryInitialInterval(d time.Duration) SetOption {
	return func(o *Options) {
		o.BatchHandlerRetryInitialInterval = d
	}
}

// WithKafkaProducerRetryMaxInterval sets the BatchHandlerRetryMaxInterval option.
func WithKafkaProducerRetryMaxInterval(d time.Duration) SetOption {
	return func(o *Options) {
		o.BatchHandlerRetryMaxInterval = d
	}
}
