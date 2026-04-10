package writer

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

type SetOption func(o *Options)

func Apply(o *Options, opts ...SetOption) {
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
}

func WithLogger(logger *slog.Logger) SetOption {
	return func(o *Options) {
		o.Logger = logger
	}
}
