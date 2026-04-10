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

type CloseTestCase struct {
	Name   string
	Setup  CloseSetup
	Params CloseParams
	Want   CloseWant
}

type CloseSetup struct {
	NodeID         string
	Common         common.Options
	PartitionCount int
	WorkerFactory  wrtr.WriteWorkerFactory
	Opts           []wrtr.SetOption
}

type CloseParams struct {
	Timeout time.Duration
}

type CloseWant struct {
	Error error
	Mocks []*mok.Mock
}

func RunCloseTest(t *testing.T, tc CloseTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		writer, err := wrtr.New(tc.Setup.NodeID, tc.Setup.Common, tc.Setup.PartitionCount, tc.Setup.WorkerFactory, tc.Setup.Opts...)
		asserterror.EqualError(t, err, nil)

		ctx, cancel := context.WithTimeout(t.Context(), tc.Params.Timeout)
		defer cancel()

		err = writer.Close(ctx)
		asserterror.EqualError(t, err, tc.Want.Error)

		infomap := mok.CheckCalls(tc.Want.Mocks)
		asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
	})
}
