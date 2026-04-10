package writer

import (
	"testing"

	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

type ReadyTestCase struct {
	Name   string
	Setup  ReadySetup
	Params ReadyParams
	Want   ReadyWant
}

type ReadySetup struct {
	NodeID         string
	Common         common.Options
	PartitionCount int
	WorkerFactory  wrtr.WriteWorkerFactory
	Opts           []wrtr.SetOption
}

type ReadyParams struct {
	Partition int
}

type ReadyWant struct {
	Ready bool
	Mocks []*mok.Mock
}

func RunReadyTest(t *testing.T, tc ReadyTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		writer, err := wrtr.New(tc.Setup.NodeID, tc.Setup.Common, tc.Setup.PartitionCount,
			tc.Setup.WorkerFactory, tc.Setup.Opts...)
		asserterror.EqualError(t, err, nil)

		ready := writer.Ready(tc.Params.Partition)
		asserterror.Equal(t, ready, tc.Want.Ready)

		_ = writer.Close(t.Context())

		infomap := mok.CheckCalls(tc.Want.Mocks)
		asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
	})
}
