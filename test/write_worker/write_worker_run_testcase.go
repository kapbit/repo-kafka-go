package writeworker

import (
	"context"
	"sync"
	"testing"

	"github.com/kapbit/repo-kafka-go/partition/common"
	wwrk "github.com/kapbit/repo-kafka-go/partition/write_worker"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

type RunTestCase struct {
	Name   string
	Setup  RunSetup
	Params RunParams
	Want   RunWant
	Err    error
}

type RunSetup struct {
	NodeID    string
	Common    common.Options
	Partition int
	Factory   wwrk.BatchHandlerFactory
	Opts      []wwrk.SetOption
}

type RunParams struct {
	Ctx         context.Context
	Interaction func(w *wwrk.WriteWorker)
}

type RunWant struct {
	Check func(t *testing.T, w *wwrk.WriteWorker)
	Mocks []*mok.Mock
}

func RunTest(t *testing.T, tc RunTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		worker, err := wwrk.New(tc.Setup.NodeID, tc.Setup.Partition, tc.Setup.Factory,
			tc.Setup.Common, tc.Setup.Opts...)
		asserterror.EqualError(t, err, nil)

		wg := &sync.WaitGroup{}
		wg.Add(1)
		go worker.Run(tc.Params.Ctx, wg)

		if tc.Params.Interaction != nil {
			tc.Params.Interaction(worker)
		}

		wg.Wait()

		if tc.Want.Check != nil {
			tc.Want.Check(t, worker)
		}

		infomap := mok.CheckCalls(tc.Want.Mocks)
		asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
	})
}
