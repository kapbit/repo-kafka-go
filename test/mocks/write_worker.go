package mocks

import (
	"context"
	"sync"

	"github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/ymz-ncnk/mok"
)

// WriteWorkerMock is a mock implementation of the writer.Worker interface.
type WriteWorkerMock struct {
	*mok.Mock
}

// NewWorkerMock returns a new instance of WorkerMock.
func NewWorkerMock() WriteWorkerMock {
	return WriteWorkerMock{mok.New("Worker")}
}

// --- Function types for registering mock behavior ---

type (
	RunFn       func(ctx context.Context, wg *sync.WaitGroup)
	ErrFn       func() error
	RequestChFn func() chan<- writer.WriteRequest
)

// --- Register methods ---

func (m WriteWorkerMock) RegisterRun(fn RunFn) WriteWorkerMock {
	m.Register("Run", fn)
	return m
}

func (m WriteWorkerMock) RegisterNRun(n int, fn RunFn) WriteWorkerMock {
	m.RegisterN("Run", n, fn)
	return m
}

func (m WriteWorkerMock) UnregisterRun() WriteWorkerMock {
	m.Unregister("Run")
	return m
}

func (m WriteWorkerMock) RegisterErr(fn ErrFn) WriteWorkerMock {
	m.Register("Err", fn)
	return m
}

func (m WriteWorkerMock) RegisterNErr(n int, fn ErrFn) WriteWorkerMock {
	m.RegisterN("Err", n, fn)
	return m
}

func (m WriteWorkerMock) UnregisterErr() WriteWorkerMock {
	m.Unregister("Err")
	return m
}

func (m WriteWorkerMock) RegisterRequestCh(fn RequestChFn) WriteWorkerMock {
	m.Register("RequestCh", fn)
	return m
}

func (m WriteWorkerMock) RegisterNRequestCh(n int, fn RequestChFn) WriteWorkerMock {
	m.RegisterN("RequestCh", n, fn)
	return m
}

func (m WriteWorkerMock) UnregisterRequestCh() WriteWorkerMock {
	m.Unregister("RequestCh")
	return m
}

// --- Interface method implementations ---

func (m WriteWorkerMock) Run(ctx context.Context, wg *sync.WaitGroup) {
	_, err := m.Call("Run", ctx, wg)
	if err != nil {
		panic(err)
	}
}

func (m WriteWorkerMock) RequestCh() chan<- writer.WriteRequest {
	results, err := m.Call("RequestCh")
	if err != nil {
		panic(err)
	}
	ch, _ := results[0].(chan<- writer.WriteRequest)
	return ch
}

func (m WriteWorkerMock) Err() error {
	results, err := m.Call("Err")
	if err != nil {
		panic(err)
	}
	if results[0] == nil {
		return nil
	}
	return results[0].(error)
}
