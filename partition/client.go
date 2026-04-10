package partition

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/repo-go/logstore"
	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
)

type Client struct {
	logger             *slog.Logger
	nodeID             string
	partitionCount     int
	adminFactory       KafkaAdminFactory
	writeWorkerFactory wrtr.WriteWorkerFactory
	consumerFactory    rdr.KafkaConsumerFactory
	commonOptions      common.Options
	options            Options
}

func NewClient(nodeID string, adminFactory KafkaAdminFactory,
	writeWorkerFactory wrtr.WriteWorkerFactory,
	consumerFactory rdr.KafkaConsumerFactory,
	commonOptions common.Options,
	opts ...SetOption,
) (client *Client, err error) {
	o := DefaultOptions()
	if err := Apply(&o, opts...); err != nil {
		return nil, err
	}
	client = &Client{
		logger:             o.Logger.With("comp", "client", "node-id", nodeID),
		nodeID:             nodeID,
		adminFactory:       adminFactory,
		writeWorkerFactory: writeWorkerFactory,
		consumerFactory:    consumerFactory,
		commonOptions:      commonOptions,
		options:            o,
	}
	client.reportStarting()
	client.partitionCount, err = client.discoverPartitionsInLoop()
	if err != nil {
		client.reportInitializationFailed(err)
		return nil, err
	}
	client.reportStarted(client.partitionCount)
	return
}

func (c *Client) discoverPartitionsInLoop() (partitionCount int, err error) {
	topics := []string{c.commonOptions.EventsTopic, c.commonOptions.CheckpointsTopic}
	return c.discoverPartitionsWithRetry(topics)
}

func (c *Client) NewWriter() (logstore.Writer, error) {
	return wrtr.New(c.nodeID, c.commonOptions, c.partitionCount, c.writeWorkerFactory,
		c.writerOptions()...)
}

func (c *Client) NewReader(partition int) (logstore.Reader, error) {
	return rdr.New(c.nodeID, partition, c.commonOptions, c.consumerFactory, c.readerOptions()...)
}

func (c *Client) PartitionCount() int {
	return c.partitionCount
}

func (c *Client) writerOptions() []wrtr.SetOption {
	return append([]wrtr.SetOption{wrtr.WithLogger(c.logger)}, c.options.Writer...)
}

func (c *Client) readerOptions() []rdr.SetOption {
	return append([]rdr.SetOption{rdr.WithLogger(c.logger)}, c.options.Reader...)
}

func (c *Client) discoverPartitionsWithRetry(topics []string) (
	partitionCount int, err error,
) {
	attempt := 0
	for {
		attempt++
		partitionCount, err = c.discoverPartitions(topics)
		if err == nil {
			return partitionCount, nil
		}

		if attempt >= c.options.DiscoverPartitionsAttempts {
			return -1, fmt.Errorf("discover partitions after %d attempts: %w",
				c.options.DiscoverPartitionsAttempts, err)
		}

		c.reportDiscoveryRetry(attempt, err, topics)
		time.Sleep(c.options.DiscoverPartitionsInitialDelay)
	}
}

func (c *Client) discoverPartitions(topics []string) (int, error) {
	if len(topics) == 0 {
		return -1, fmt.Errorf("no topics provided")
	}
	// configMap := maps.Clone(c.options.KafkaAdminConfigMap)
	// admin, err := c.options.KafkaAdminFactory.Create(&configMap)
	admin, err := c.adminFactory.Create()
	if err != nil {
		return -1, fmt.Errorf("create admin client: %w", err)
	}
	if admin == nil {
		return -1, fmt.Errorf("admin client is nil")
	}
	defer admin.Close()

	metadata, err := admin.GetMetadata(nil, true,
		int(c.options.GetMetadataTimeout.Milliseconds()))
	if err != nil {
		return -1, common.MapKafkaError(err)
	}
	if metadata == nil {
		return -1, fmt.Errorf("metadata is nil")
	}
	minPartitions, err := minPartitionCount(metadata, topics)
	if err != nil {
		return -1, err
	}

	c.reportMetadataSuccess(topics, minPartitions)
	return minPartitions, nil
}

func (c *Client) reportStarting() {
	c.logger.Info("client starting")
}

func (c *Client) reportStarted(count int) {
	c.logger.Info("client started",
		"partitions", count)
}

func (c *Client) reportInitializationFailed(err error) {
	c.logger.Error("client initialization failed", "error", err)
}

func (c *Client) reportDiscoveryRetry(attempt int, err error,
	topics []string,
) {
	c.logger.Warn("partition discovery failed, retrying",
		"attempt", attempt,
		"topics", topics,
		"error", err)
}

func (c *Client) reportMetadataSuccess(topics []string, minCount int) {
	c.logger.Debug("metadata fetched",
		"topics", topics,
		"min_partitions", minCount)
}

func minPartitionCount(metadata *kafka.Metadata, topics []string) (int, error) {
	if metadata == nil {
		return 0, fmt.Errorf("metadata is nil")
	}
	if metadata.Topics == nil {
		return 0, fmt.Errorf("metadata.Topics is nil")
	}
	minPartitions := -1
	for _, requiredTopic := range topics {
		topicMeta, ok := metadata.Topics[requiredTopic]
		if !ok {
			return 0, fmt.Errorf("topic %q not found in cluster metadata", requiredTopic)
		}
		if err := common.MapKafkaError(topicMeta.Error); err != nil {
			return 0, err
		}
		count := len(topicMeta.Partitions)
		if count == 0 {
			return 0, fmt.Errorf("topic %q exists but has 0 partitions", requiredTopic)
		}
		if minPartitions == -1 || count < minPartitions {
			minPartitions = count
		}
	}
	return minPartitions, nil
}
