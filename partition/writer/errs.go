package writer

import (
	"fmt"
)

func NewInvalidPartition(partition, partitionCount int) error {
	return fmt.Errorf("invalid partition %d: client initialized with %d partitions",
		partition, partitionCount)
}

func NewPartitionConnectionNotReady(partition int) error {
	return fmt.Errorf("partition %d connection is not ready", partition)
}

func NewCloseInterruptedError(cause error) error {
	return fmt.Errorf("writer close interrupted before workers finished: %w", cause)
}

func NewTransactionFailedError(cause error) error {
	return fmt.Errorf("transaction failed: %w", cause)
}

func NewCreateWorkerError(partition int, cause error) error {
	return fmt.Errorf("create worker for partition %d: %w", partition, cause)
}
