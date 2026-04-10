package mocks

import (
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/kapbit/repo-kafka-go/partition"
	"github.com/ymz-ncnk/mok"
)

// KafkaAdminMock is a mock implementation of the partition.KafkaAdmin interface.
type KafkaAdminMock struct {
	*mok.Mock
}

// NewKafkaAdminMock returns a new instance of KafkaAdminMock.
func NewKafkaAdminMock() KafkaAdminMock {
	return KafkaAdminMock{mok.New("KafkaAdmin")}
}

// --- Function types for registering mock behavior ---

type (
	GetMetadataFn func(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error)
	AdminCloseFn  func()
)

// --- Register methods ---

func (m KafkaAdminMock) RegisterGetMetadata(fn GetMetadataFn) KafkaAdminMock {
	m.Register("GetMetadata", fn)
	return m
}

func (m KafkaAdminMock) RegisterClose(fn AdminCloseFn) KafkaAdminMock {
	m.Register("Close", fn)
	return m
}

func (m KafkaAdminMock) RegisterCloseN(n int, fn AdminCloseFn) KafkaAdminMock {
	m.RegisterN("Close", n, fn)
	return m
}

// --- Interface method implementations ---

func (m KafkaAdminMock) GetMetadata(topic *string, allTopics bool, timeoutMs int) (*kafka.Metadata, error) {
	res, err := m.Call("GetMetadata", topic, allTopics, timeoutMs)
	if err != nil {
		panic(err)
	}
	metadata, _ := res[0].(*kafka.Metadata)
	e, _ := res[1].(error)
	return metadata, e
}

func (m KafkaAdminMock) Close() {
	_, err := m.Call("Close")
	if err != nil {
		panic(err)
	}
}

// Ensure KafkaAdminMock implements partition.KafkaAdmin
var _ partition.KafkaAdmin = (*KafkaAdminMock)(nil)
