package reader

import (
	"testing"

	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

type NewTestCase struct {
	Name   string
	Params NewParams
	Want   NewWant
}

type NewParams struct {
	NodeID    string
	Partition int
	Common    common.Options
	Factory   rdr.KafkaConsumerFactory
	Opts      []rdr.SetOption
}

type NewWant struct {
	Error error
	Mocks []*mok.Mock
}

func RunNewTest(t *testing.T, tc NewTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		// 1. Call New
		_, err := rdr.New(tc.Params.NodeID, tc.Params.Partition, tc.Params.Common, tc.Params.Factory, tc.Params.Opts...)

		// 2. Assert error
		asserterror.EqualDeep(t, err, tc.Want.Error)

		// 3. Check mocks
		infomap := mok.CheckCalls(tc.Want.Mocks)
		asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
	})
}
