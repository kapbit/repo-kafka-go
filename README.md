# repo-kafka-go

`repo-kafka-go` provides a Kafka-based backend for the 
[repo-go](https://github.com/kapbit/repo-go) `Repository`, offering 
a robust, partition-oriented event store specifically designed for use with 
[Kapbit](https://github.com/kapbit/kapbit-go).

## Features

- **Kafka-Backed Storage**: Leverages Kafka for durable, scalable event logging.
- **Partition Management**: Organizes data across Kafka partitions, mapping them
  to repository partitions.
- **Transactional Support**: Uses Kafka transactions for atomic writes.
- **Fencing**: Implements writer fencing to ensure only one active writer can 
  append to a partition at a time, preventing split-brain scenarios.
- **Batch Handling**: Efficiently handles event batches for high-throughput 
  scenarios.

## Usage

```go
import (
    "context"
    "log/slog"
    "github.com/kapbit/repo-kafka-go"
)

func main() {
    ctx := context.Background()

    // Initialize the repository
    repo, err := repokafka.New(ctx,
        repokafka.WithNodeID("node-1"),
        repokafka.WithBootstrapServers("localhost:9092"),
    )
    if err != nil {
        panic(err)
    }
    defer repo.Close(ctx)

    // Use the repository as defined in repo-go...
}
```

## Configuration

`repo-kafka-go` provides extensive configuration options through the `Options` 
struct and `SetOption` functions.

Key options include:
- `WithNodeID(nodeID string)`: Sets the unique identifier for the repository node.
- `WithBootstrapServers(servers string)`: Sets the Kafka bootstrap servers.
- `WithKafkaProducerConfigMap(config kafka.ConfigMap)`: Customizes the underlying
  Kafka producer.
- `WithKafkaConsumerConfigMap(config kafka.ConfigMap)`: Customizes the underlying 
  Kafka consumer.
- `WithWriteWorker(opts ...wwrk.SetOption)`: Configures the internal write workers.
- `WithBatchHandler(opts ...bhdlr.SetOption)`: Configures the batch processing 
  of events.

Refer to [options.go](options.go) for a full list of available options and their default values.

## Testing

The project includes unit tests and an integration test suite that requires a 
Kafka environment.

To run the integration tests:
```bash
go test -v -tags=integration ./test/integration/...
```
*Note: This requires Docker and Docker Compose to set up the Kafka environment.*
