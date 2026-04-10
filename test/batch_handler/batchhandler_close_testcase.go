package batchwriter

import (
	"context"
	"testing"

	bhdlr "github.com/kapbit/repo-kafka-go/partition/batch_handler"
	"github.com/kapbit/repo-kafka-go/partition/common"
	asserterror "github.com/ymz-ncnk/assert/error"
	assertfatal "github.com/ymz-ncnk/assert/fatal"
	"github.com/ymz-ncnk/mok"
)

type CloseTestCase struct {
	Name   string
	Setup  CloseSetup
	Params CloseParams
	Action func(t *testing.T, handler *bhdlr.BatchHandler)
	Want   CloseWant
}

type CloseSetup struct {
	Ctx       context.Context
	NodeID    string
	Common    common.Options
	Partition int
	TxnlID    string
	Factory   bhdlr.KafkaProducerFactory
	Opts      []bhdlr.SetOption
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
		handler, err := bhdlr.New(tc.Setup.Ctx, tc.Setup.NodeID, tc.Setup.Partition,
			tc.Setup.TxnlID, tc.Setup.Common, tc.Setup.Factory, tc.Setup.Opts...)
		assertfatal.EqualError(t, err, nil)
		if tc.Action != nil {
			tc.Action(t, handler)
		}

		err = handler.Close(tc.Params.Ctx)
		asserterror.EqualError(t, err, tc.Want.Error)

		infomap := mok.CheckCalls(tc.Want.Mocks)
		asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
	})
}
