package mocks

import (
	wwrk "github.com/kapbit/repo-kafka-go/partition/write_worker"
	"github.com/ymz-ncnk/mok"
)

// BatchHandlerFactoryMock is a mock implementation of the wwrk.BatchHandlerFactory interface.
type BatchHandlerFactoryMock struct {
	*mok.Mock
}

// NewBatchHandlerFactoryMock returns a new instance of BatchHandlerFactoryMock.
func NewBatchHandlerFactoryMock() BatchHandlerFactoryMock {
	return BatchHandlerFactoryMock{mok.New("BatchHandlerFactory")}
}

// --- Function types for registering mock behavior ---

type CreateBatchHandlerFn func(nodeID string, partition int) (wwrk.BatchHandler, error)

// --- Register methods ---

func (m BatchHandlerFactoryMock) RegisterCreate(fn CreateBatchHandlerFn) BatchHandlerFactoryMock {
	m.Register("Create", fn)
	return m
}

func (m BatchHandlerFactoryMock) RegisterNCreate(n int, fn CreateBatchHandlerFn) BatchHandlerFactoryMock {
	m.RegisterN("Create", n, fn)
	return m
}

func (m BatchHandlerFactoryMock) UnregisterCreate() BatchHandlerFactoryMock {
	m.Unregister("Create")
	return m
}

// --- Interface method implementations ---

func (m BatchHandlerFactoryMock) Create(nodeID string, partition int) (wwrk.BatchHandler, error) {
	results, err := m.Call("Create", nodeID, partition)
	if err != nil {
		panic(err)
	}
	p, _ := results[0].(wwrk.BatchHandler)
	e, _ := results[1].(error)
	return p, e
}
