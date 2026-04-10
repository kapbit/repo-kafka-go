package mocks

import (
	"github.com/kapbit/repo-kafka-go/partition"
	"github.com/ymz-ncnk/mok"
)

// KafkaAdminFactoryMock is a mock implementation of the partition.KafkaAdminFactory interface.
type KafkaAdminFactoryMock struct {
	*mok.Mock
}

// NewKafkaAdminFactoryMock returns a new instance of KafkaAdminFactoryMock.
func NewKafkaAdminFactoryMock() KafkaAdminFactoryMock {
	return KafkaAdminFactoryMock{mok.New("KafkaAdminFactory")}
}

// --- Function types for registering mock behavior ---

type CreateAdminFn func() (partition.KafkaAdmin, error)

// --- Register methods ---

func (m KafkaAdminFactoryMock) RegisterCreate(fn CreateAdminFn) KafkaAdminFactoryMock {
	m.Register("Create", fn)
	return m
}

func (m KafkaAdminFactoryMock) RegisterCreateN(n int, fn CreateAdminFn) KafkaAdminFactoryMock {
	m.RegisterN("Create", n, fn)
	return m
}

// --- Interface method implementations ---

func (m KafkaAdminFactoryMock) Create() (partition.KafkaAdmin, error) {
	res, err := m.Call("Create")
	if err != nil {
		panic(err)
	}
	admin, _ := res[0].(partition.KafkaAdmin)
	e, _ := res[1].(error)
	return admin, e
}

// Ensure KafkaAdminFactoryMock implements partition.KafkaAdminFactory
var _ partition.KafkaAdminFactory = (*KafkaAdminFactoryMock)(nil)
