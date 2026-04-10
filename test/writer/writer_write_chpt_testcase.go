package writer

import (
	"context"
	"testing"
	"time"

	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

type WriteCheckpointTestCase struct {
	Name   string
	Setup  WriteCheckpointSetup
	Params WriteCheckpointParams
	Want   WriteCheckpointWant
}

type WriteCheckpointSetup struct {
	NodeID         string
	Common         common.Options
	PartitionCount int
	WorkerFactory  wrtr.WriteWorkerFactory
	Opts           []wrtr.SetOption
}

type WriteCheckpointParams struct {
	Timeout   time.Duration
	Partition int
	Chpt      int64
}

type WriteCheckpointWant struct {
	Error error
	Check func(t *testing.T, err error)
	Mocks []*mok.Mock
}

func RunWriteCheckpointTest(t *testing.T, tc WriteCheckpointTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		writer, err := wrtr.New(tc.Setup.NodeID, tc.Setup.Common, tc.Setup.PartitionCount,
			tc.Setup.WorkerFactory, tc.Setup.Opts...)
		asserterror.EqualError(t, err, nil)

		ctx, cancel := context.WithTimeout(t.Context(), tc.Params.Timeout)
		defer cancel()

		err = writer.WriteCheckpoint(ctx, tc.Params.Partition, tc.Params.Chpt)
		asserterror.EqualError(t, err, tc.Want.Error)

		err = writer.Close(ctx)
		asserterror.EqualError(t, err, nil)

		if tc.Want.Check != nil {
			tc.Want.Check(t, err)
		}

		infomap := mok.CheckCalls(tc.Want.Mocks)
		asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
	})
}
