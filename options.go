package repokafka

import (
	"errors"
	"log/slog"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/repo-go"
	prtn "github.com/kapbit/repo-kafka-go/partition"
	bhdlr "github.com/kapbit/repo-kafka-go/partition/batch_handler"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wwrk "github.com/kapbit/repo-kafka-go/partition/write_worker"
)

// Options represents the configuration for a Kafka-backed repository.
type Options struct {
	Logger *slog.Logger
	Common []common.SetOption

	NodeID string
	Repo   []repo.SetOption
	Client []prtn.SetOption

	WriteWorker  []wwrk.SetOption
	BatchHandler []bhdlr.SetOption

	KafkaAdminConfigMap    kafka.ConfigMap
	KafkaProducerConfigMap kafka.ConfigMap
	KafkaConsumerConfigMap kafka.ConfigMap
}

// DefaultOptions returns the default Options.
func DefaultOptions() Options {
	return Options{
		Logger: slog.Default(),

		Repo:   []repo.SetOption{},
		Client: []prtn.SetOption{},

		Common: []common.SetOption{},

		KafkaAdminConfigMap: kafka.ConfigMap{
			"socket.timeout.ms": 60000,
		},

		KafkaProducerConfigMap: kafka.ConfigMap{
			"enable.idempotence": true,
			"acks":               "all",

			"retries":                               2147483647,
			"max.in.flight.requests.per.connection": 5,

			"linger.ms":        5,
			"compression.type": "lz4",

			"request.timeout.ms":  30000,
			"delivery.timeout.ms": 60000,

			"socket.timeout.ms":      60000,
			"transaction.timeout.ms": 60000,

			"retry.backoff.ms": 100,

			// Metadata refresh interval
			"topic.metadata.refresh.interval.ms": 300000, // 5 minutes
		},

		KafkaConsumerConfigMap: kafka.ConfigMap{
			// OFFSSET SETTINGS
			// Do not save offsets automatically
			"enable.auto.commit": false,
			// Do not even track them in local memory
			"enable.auto.offset.store": false,
			// Start from the beginning if no offset exists
			"auto.offset.reset": "earliest",

			// PERFORMANCE & TIMEOUTS
			"socket.timeout.ms":     60000,
			"session.timeout.ms":    45000,
			"heartbeat.interval.ms": 3000,
			"max.poll.interval.ms":  300000, // 5 minutes

			"fetch.wait.max.ms": 500,
			"fetch.min.bytes":   1,

			"isolation.level": "read_committed",
		},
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
	return func(o *Options) { o.Logger = logger }
}

// WithNodeID sets the NodeID option.
func WithNodeID(nodeID string) SetOption {
	return func(o *Options) { o.NodeID = nodeID }
}

// WithRepo sets the Repo option.
func WithRepo(opts ...repo.SetOption) SetOption {
	return func(o *Options) { o.Repo = opts }
}

// WithClient sets the Client option.
func WithClient(opts ...prtn.SetOption) SetOption {
	return func(o *Options) { o.Client = opts }
}

// WithWriteWorker sets the WriteWorker option.
func WithWriteWorker(opts ...wwrk.SetOption) SetOption {
	return func(o *Options) { o.WriteWorker = opts }
}

// WithBatchHandler sets the BatchHandler option.
func WithBatchHandler(opts ...bhdlr.SetOption) SetOption {
	return func(o *Options) { o.BatchHandler = opts }
}

// WithCommon sets the Common option.
func WithCommon(opts ...common.SetOption) SetOption {
	return func(o *Options) {
		o.Common = append(o.Common, opts...)
	}
}

// WithKafkaAdminConfigMap sets the KafkaAdminConfigMap option.
func WithKafkaAdminConfigMap(m kafka.ConfigMap) SetOption {
	return func(o *Options) { o.KafkaAdminConfigMap = m }
}

// WithKafkaProducerConfigMap sets the KafkaProducerConfigMap option.
func WithKafkaProducerConfigMap(m kafka.ConfigMap) SetOption {
	return func(o *Options) { o.KafkaProducerConfigMap = m }
}

// WithKafkaConsumerConfigMap sets the KafkaConsumerConfigMap option.
func WithKafkaConsumerConfigMap(m kafka.ConfigMap) SetOption {
	return func(o *Options) { o.KafkaConsumerConfigMap = m }
}

// WithBootstrapServers sets the bootstrap.servers for admin, producer, and
// consumer.
func WithBootstrapServers(boostrapServers string) SetOption {
	return func(o *Options) {
		o.KafkaAdminConfigMap["bootstrap.servers"] = boostrapServers
		o.KafkaProducerConfigMap["bootstrap.servers"] = boostrapServers
		o.KafkaConsumerConfigMap["bootstrap.servers"] = boostrapServers
	}
}

// Validate validates the Options.
func (o *Options) Validate() error {
	if o.NodeID == "" {
		return errors.New("NodeID is required")
	}
	// Common options are validated in New() when applied.
	if b, _ := o.KafkaAdminConfigMap.Get("bootstrap.servers", ""); b == "" {
		return errors.New("KafkaAdminConfigMap: bootstrap.servers is required")
	}
	if b, _ := o.KafkaProducerConfigMap.Get("bootstrap.servers", ""); b == "" {
		return errors.New("KafkaProducerConfigMap: bootstrap.servers is required")
	}
	if b, _ := o.KafkaConsumerConfigMap.Get("bootstrap.servers", ""); b == "" {
		return errors.New("KafkaConsumerConfigMap: bootstrap.servers is required")
	}
	return nil
}
