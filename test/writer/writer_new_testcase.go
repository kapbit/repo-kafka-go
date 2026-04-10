package writer

import (
	"testing"

	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

type NewTestCase struct {
	Name   string
	Params NewParams
	Want   NewWant
}

type NewParams struct {
	NodeID         string
	Common         common.Options
	PartitionCount int
	Factory        wrtr.WriteWorkerFactory
	Opts           []wrtr.SetOption
}

type NewWant struct {
	Error error
	Mocks []*mok.Mock
}

func RunNewTest(t *testing.T, tc NewTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		writer, err := wrtr.New(tc.Params.NodeID, tc.Params.Common, tc.Params.PartitionCount,
			tc.Params.Factory, tc.Params.Opts...)

		asserterror.EqualError(t, err, tc.Want.Error)
		if tc.Want.Error == nil {
			if writer == nil {
				t.Fatal("writer should not be nil on success")
			}
			// Close writer to stop employees
			_ = writer.Close(t.Context())
		}

		infomap := mok.CheckCalls(tc.Want.Mocks)
		asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
	})
}
