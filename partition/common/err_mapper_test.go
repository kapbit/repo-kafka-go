package common

import (
	"errors"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/kapbit-go/codes"
)

type persistenceError interface {
	Kind() codes.PersistenceErrorKind
}

func TestMapKafkaError(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		wantKind codes.PersistenceErrorKind
		isNil    bool
	}{
		{
			name:  "nil error should return nil",
			err:   nil,
			isNil: true,
		},
		{
			name:     "unknown error should map to PersistenceKindOther",
			err:      errors.New("some unknown error"),
			wantKind: codes.PersistenceKindOther,
		},
		{
			name:     "kafka.ErrInvalidProducerEpoch should map to PersistenceKindNoActiveWriter",
			err:      kafka.NewError(kafka.ErrInvalidProducerEpoch, "", false),
			wantKind: codes.PersistenceKindFenced,
		},
		{
			name:     "kafka.ErrInvalidMsg should map to PersistenceKindRejection",
			err:      kafka.NewError(kafka.ErrInvalidMsg, "", false),
			wantKind: codes.PersistenceKindRejection,
		},
		{
			name:     "kafka.ErrRequestTimedOut should map to PersistenceKindUnknownState",
			err:      kafka.NewError(kafka.ErrRequestTimedOut, "", false),
			wantKind: codes.PersistenceKindUnknownState,
		},
		{
			name:     "unknown kafka.Error should map to PersistenceKindOther",
			err:      kafka.NewError(kafka.ErrValueSerialization, "unknown", false),
			wantKind: codes.PersistenceKindOther,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := MapKafkaError(tt.err)
			if tt.isNil {
				if got != nil {
					t.Errorf("expected nil error, got %v", got)
				}
				return
			}

			var pErr persistenceError
			if !errors.As(got, &pErr) {
				t.Fatalf("expected persistenceError, got %T", got)
			}
			if pErr.Kind() != tt.wantKind {
				t.Errorf("expected Kind %v, got %v", tt.wantKind, pErr.Kind())
			}
		})
	}
}
