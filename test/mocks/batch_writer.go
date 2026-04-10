package mocks

import (
	"context"

	"github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/ymz-ncnk/mok"
)

// BatchWriterMock is a mock implementation of the writer.Producer interface.
type BatchWriterMock struct {
	*mok.Mock
}

// NewBatchWriterMock returns a new instance of ProducerMock.
func NewBatchWriterMock() BatchWriterMock {
	return BatchWriterMock{mok.New("Producer")}
}

// --- Function types for registering mock behavior ---

type (
	HandleBatchFn func(ctx context.Context, batch []writer.WriteRequest) error
	CloseFn       func(ctx context.Context) error
)

// --- Register methods ---

func (m BatchWriterMock) RegisterHandleBatch(fn HandleBatchFn) BatchWriterMock {
	m.Register("HandleBatch", fn)
	return m
}

func (m BatchWriterMock) RegisterNHandleBatch(n int, fn HandleBatchFn) BatchWriterMock {
	m.RegisterN("HandleBatch", n, fn)
	return m
}

func (m BatchWriterMock) UnregisterHandleBatch() BatchWriterMock {
	m.Unregister("HandleBatch")
	return m
}

func (m BatchWriterMock) RegisterClose(fn CloseFn) BatchWriterMock {
	m.Register("Close", fn)
	return m
}

func (m BatchWriterMock) RegisterNClose(n int, fn CloseFn) BatchWriterMock {
	m.RegisterN("Close", n, fn)
	return m
}

func (m BatchWriterMock) UnregisterClose() BatchWriterMock {
	m.Unregister("Close")
	return m
}

// --- Interface method implementations ---

func (m BatchWriterMock) HandleBatch(ctx context.Context, batch []writer.WriteRequest) error {
	results, err := m.Call("HandleBatch", ctx, batch)
	if err != nil {
		panic(err)
	}
	e, _ := results[0].(error)
	return e
}

func (m BatchWriterMock) Close(ctx context.Context) error {
	results, err := m.Call("Close", ctx)
	if err != nil {
		panic(err)
	}
	e, _ := results[0].(error)
	return e
}
