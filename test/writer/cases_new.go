package writer

import (
	"fmt"

	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	"github.com/ymz-ncnk/mok"
)

func CaseNewCreateWorkerError() NewTestCase {
	name := "Should return error if worker creation fails"

	var (
		factory   = mocks.NewWorkerFactoryMock()
		createErr = fmt.Errorf("create error")
	)

	factory.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return nil, createErr
		},
	)

	return NewTestCase{
		Name: name,
		Params: NewParams{
			NodeID:         "node-0",
			Common:         common.DefaultOptions(),
			PartitionCount: 1,
			Factory:        factory,
		},
		Want: NewWant{
			Error: wrtr.NewCreateWorkerError(0, createErr),
			Mocks: []*mok.Mock{factory.Mock},
		},
	}
}
