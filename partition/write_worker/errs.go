package writeworker

import "fmt"

func NewStorageDisconnectedError(lastErr error) error {
	return fmt.Errorf("storage disconnected, retrying connection: %w",
		lastErr)
}
