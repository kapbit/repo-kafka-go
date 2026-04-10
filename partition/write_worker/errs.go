package writeworker

import "fmt"

// NewStorageDisconnectedError returns an error indicating that the storage
// is disconnected and the worker is retrying the connection.
func NewStorageDisconnectedError(lastErr error) error {
	return fmt.Errorf("storage disconnected, retrying connection: %w", lastErr)
}
