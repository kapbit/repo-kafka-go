package writer

import (
	"fmt"
)

// NewInvalidPartition returns an error indicating the partition is out of bounds.
func NewInvalidPartition(partition, partitionCount int) error {
	return fmt.Errorf("invalid partition %d: client initialized with %d partitions",
		partition, partitionCount)
}

// NewPartitionConnectionNotReady returns an error indicating the worker for the
// partition is not ready.
func NewPartitionConnectionNotReady(partition int) error {
	return fmt.Errorf("partition %d connection is not ready", partition)
}

// NewCloseInterruptedError returns an error indicating the writer close was
// interrupted.
func NewCloseInterruptedError(cause error) error {
	return fmt.Errorf("writer close interrupted before workers finished: %w", cause)
}

// NewTransactionFailedError returns an error indicating a transaction failure.
func NewTransactionFailedError(cause error) error {
	return fmt.Errorf("transaction failed: %w", cause)
}

// NewCreateWorkerError returns an error indicating a failure to create a worker.
func NewCreateWorkerError(partition int, cause error) error {
	return fmt.Errorf("create worker for partition %d: %w", partition, cause)
}
