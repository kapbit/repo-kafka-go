package common

import (
	"context"
	"errors"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/kapbit-go/codes"
)

func MapKafkaError(err error) error {
	if err == nil {
		return nil
	}
	if err == context.Canceled || err == context.DeadlineExceeded {
		return err
	}

	var pErr *codes.PersistenceError
	if errors.As(err, &pErr) {
		return err
	}

	var kErr kafka.Error
	if !errors.As(err, &kErr) {
		return codes.NewPersistenceError(err, codes.PersistenceKindOther)
	}

	switch kErr.Code() {
	case kafka.ErrNoError:
		return nil
	// 1. Fencing (NoActiveWriter)
	case kafka.ErrInvalidProducerEpoch,
		kafka.ErrProducerFenced,
		kafka.ErrTransactionCoordinatorFenced,
		kafka.ErrFencedLeaderEpoch,
		kafka.ErrFencedInstanceID,
		kafka.ErrFenced:
		return codes.NewPersistenceError(err, codes.PersistenceKindFenced)

	// 2. Rejection (Permanent)
	case kafka.ErrInvalidMsg,
		kafka.ErrMsgSizeTooLarge,
		kafka.ErrTopicAuthorizationFailed,
		kafka.ErrTransactionalIDAuthorizationFailed,
		kafka.ErrInvalidConfig,
		kafka.ErrPolicyViolation:
		return codes.NewPersistenceError(err, codes.PersistenceKindRejection)

	// 3. Unknown State (Ambiguous)
	case kafka.ErrRequestTimedOut,
		kafka.ErrNotEnoughReplicasAfterAppend,
		kafka.ErrInvalidTxnState,
		kafka.ErrPurgeInflight,
		kafka.ErrTimedOut,
		kafka.ErrAllBrokersDown,
		kafka.ErrBrokerNotAvailable,
		kafka.ErrTransport:
		return codes.NewPersistenceError(err, codes.PersistenceKindUnknownState)

	// 4. Default to Other (Retriable Infrastructure)
	default:
		return codes.NewPersistenceError(err, codes.PersistenceKindOther)
	}
}
