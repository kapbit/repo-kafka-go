package partition

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
)

// Options represents the configuration for the partition client.
type Options struct {
	Logger *slog.Logger

	GetMetadataTimeout             time.Duration
	DiscoverPartitionsAttempts     int
	DiscoverPartitionsInitialDelay time.Duration

	Writer []wrtr.SetOption
	Reader []rdr.SetOption
	Common []common.SetOption
}

// DefaultOptions returns the default Options.
func DefaultOptions() Options {
	return Options{
		Logger: slog.Default(),

		GetMetadataTimeout:             5 * time.Second,
		DiscoverPartitionsAttempts:     3,
		DiscoverPartitionsInitialDelay: 1 * time.Second,
		Common:                         []common.SetOption{},
	}
}

// SetOption is a function that sets an option on the Options struct.
type SetOption func(*Options)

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
	return func(opts *Options) {
		opts.Logger = logger
	}
}

// WithGetMetadataTimeout sets the GetMetadataTimeout option.
func WithGetMetadataTimeout(timeout time.Duration) SetOption {
	return func(o *Options) {
		o.GetMetadataTimeout = timeout
	}
}

// WithDiscoverPartitionsAttempts sets the DiscoverPartitionsAttempts option.
func WithDiscoverPartitionsAttempts(attempts int) SetOption {
	return func(o *Options) {
		o.DiscoverPartitionsAttempts = attempts
	}
}

// WithDiscoverPartitionsInitialDelay sets the DiscoverPartitionsInitialDelay option.
func WithDiscoverPartitionsInitialDelay(delay time.Duration) SetOption {
	return func(o *Options) {
		o.DiscoverPartitionsInitialDelay = delay
	}
}

// WithWriter sets the Writer option.
func WithWriter(opts ...wrtr.SetOption) SetOption {
	return func(o *Options) {
		o.Writer = append(o.Writer, opts...)
	}
}

// WithReader sets the Reader option.
func WithReader(opts ...rdr.SetOption) SetOption {
	return func(o *Options) {
		o.Reader = append(o.Reader, opts...)
	}
}

// WithCommon sets the Common option.
func WithCommon(opts ...common.SetOption) SetOption {
	return func(o *Options) {
		o.Common = append(o.Common, opts...)
	}
}

// Validate validates the Options.
func (o Options) Validate() error {
	if o.Logger == nil {
		return fmt.Errorf("logger cannot be nil")
	}
	if o.DiscoverPartitionsAttempts <= 0 {
		return fmt.Errorf("DiscoverPartitionsAttempts must be at least 1, got %d",
			o.DiscoverPartitionsAttempts)
	}
	if o.DiscoverPartitionsInitialDelay <= 0 {
		return fmt.Errorf("DiscoverPartitionsInitialDelay must be positive, got %v",
			o.DiscoverPartitionsInitialDelay)
	}
	if o.GetMetadataTimeout <= 0 {
		return fmt.Errorf("GetMetadataTimeout must be positive, got %v",
			o.GetMetadataTimeout)
	}
	return nil
}
