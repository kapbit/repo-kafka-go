package common

import (
	"fmt"
)

const (
	DefaultServiceBundle   = "default-bundle"
	EventsTopicSuffix      = "events"
	CheckpointsTopicSuffix = "checkpoints"
)

// Options represents common options for the partition client.
type Options struct {
	ServiceBundle         string
	EventsTopic           string
	CheckpointsTopic      string
	TransactionalIDPrefix string
}

// DefaultOptions returns the default Options.
func DefaultOptions() Options {
	return Options{
		ServiceBundle:         DefaultServiceBundle,
		EventsTopic:           TopicName(DefaultServiceBundle, EventsTopicSuffix),
		CheckpointsTopic:      TopicName(DefaultServiceBundle, CheckpointsTopicSuffix),
		TransactionalIDPrefix: "kapbit",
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

// WithServiceBundle sets the ServiceBundle option and updates the topic names
// accordingly.
func WithServiceBundle(serviceBundle string) SetOption {
	return func(o *Options) {
		o.ServiceBundle = serviceBundle
		o.EventsTopic = TopicName(serviceBundle, EventsTopicSuffix)
		o.CheckpointsTopic = TopicName(serviceBundle, CheckpointsTopicSuffix)
	}
}

// WithEventsTopic sets the EventsTopic option.
func WithEventsTopic(eventsTopic string) SetOption {
	return func(o *Options) { o.EventsTopic = eventsTopic }
}

// WithCheckpointsTopic sets the CheckpointsTopic option.
func WithCheckpointsTopic(checkpointsTopic string) SetOption {
	return func(o *Options) { o.CheckpointsTopic = checkpointsTopic }
}

// WithTransactionalIDPrefix sets the TransactionalIDPrefix option.
func WithTransactionalIDPrefix(prefix string) SetOption {
	return func(o *Options) { o.TransactionalIDPrefix = prefix }
}

// Validate validates the Options.
func (o *Options) Validate() error {
	if o.ServiceBundle == "" {
		return fmt.Errorf("ServiceBundle cannot be empty")
	}
	if o.EventsTopic == "" {
		return fmt.Errorf("EventsTopic cannot be empty")
	}
	if o.CheckpointsTopic == "" {
		return fmt.Errorf("CheckpointsTopic cannot be empty")
	}
	if o.EventsTopic == o.CheckpointsTopic {
		return fmt.Errorf("EventsTopic and CheckpointsTopic must be different")
	}
	return nil
}
