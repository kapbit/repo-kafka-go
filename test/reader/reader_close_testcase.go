package reader

import (
	"context"
	"testing"

	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"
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
	NodeID    string
	Common    common.Options
	Partition int
	Factory   rdr.KafkaConsumerFactory
	Opts      []rdr.SetOption
}

type CloseParams struct {
	Ctx context.Context
}

type CloseWant struct {
	Error error
	Mocks []*mok.Mock
}

func RunCloseTest(t *testing.T, tc CloseTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		// 1. Create reader
		reader, err := rdr.New(tc.Setup.NodeID, tc.Setup.Partition, tc.Setup.Common, tc.Setup.Factory, tc.Setup.Opts...)
		if err != nil {
			t.Fatalf("failed to create reader: %v", err)
		}

		// 2. Call Close
		err = reader.Close(tc.Params.Ctx)

		// 3. Assert error
		asserterror.EqualDeep(t, err, tc.Want.Error)

		// 4. Check mocks
		infomap := mok.CheckCalls(tc.Want.Mocks)
		asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
	})
}
