package batchhandler

import (
	"log/slog"
)

type Options struct {
	Logger *slog.Logger
}

func DefaultOptions() Options {
	return Options{
		Logger: slog.Default(),
	}
}

type SetOption func(*Options)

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

func (o Options) Validate() error {
	return nil
}
