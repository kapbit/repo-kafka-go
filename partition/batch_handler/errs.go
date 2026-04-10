package batchhandler

import "errors"

// ErrTransactionFailed is returned when a Kafka transaction fails.
var ErrTransactionFailed = errors.New("transaction failed")
