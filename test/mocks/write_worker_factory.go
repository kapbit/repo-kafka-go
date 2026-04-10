package mocks

import (
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/ymz-ncnk/mok"
)

// WriteWorkerFactoryMock is a mock implementation of the writer.WorkerFactory interface.
type WriteWorkerFactoryMock struct {
	*mok.Mock
}

// NewWorkerFactoryMock returns a new instance of WorkerFactoryMock.
func NewWorkerFactoryMock() WriteWorkerFactoryMock {
	return WriteWorkerFactoryMock{mok.New("WorkerFactory")}
}

// --- Function types for registering mock behavior ---

type CreateWorkerFn func(nodeID string, partition int) (wrtr.WriteWorker, error)

// --- Register methods ---

func (m WriteWorkerFactoryMock) RegisterCreate(fn CreateWorkerFn) WriteWorkerFactoryMock {
	m.Register("Create", fn)
	return m
}

func (m WriteWorkerFactoryMock) RegisterNCreate(n int, fn CreateWorkerFn) WriteWorkerFactoryMock {
	m.RegisterN("Create", n, fn)
	return m
}

func (m WriteWorkerFactoryMock) UnregisterCreate() WriteWorkerFactoryMock {
	m.Unregister("Create")
	return m
}

// --- Interface method implementations ---

func (m WriteWorkerFactoryMock) Create(nodeID string, partition int) (wrtr.WriteWorker, error) {
	results, err := m.Call("Create", nodeID, partition)
	if err != nil {
		panic(err)
	}
	w, _ := results[0].(wrtr.WriteWorker)
	e, _ := results[1].(error)
	return w, e
}
