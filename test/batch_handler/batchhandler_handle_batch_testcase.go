package batchwriter

import (
	"context"
	"testing"

	bhdlr "github.com/kapbit/repo-kafka-go/partition/batch_handler"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	asserterror "github.com/ymz-ncnk/assert/error"
	assertfatal "github.com/ymz-ncnk/assert/fatal"
	"github.com/ymz-ncnk/mok"
)

type HandleBatchTestCase struct {
	Name   string
	Setup  HandleBatchSetup
	Params HandleBatchParams
	Want   HandleBatchWant
}

type HandleBatchSetup struct {
	Ctx       context.Context
	NodeID    string
	Common    common.Options
	Partition int
	TxnlID    string
	Factory   bhdlr.KafkaProducerFactory
	Opts      []bhdlr.SetOption
}

type HandleBatchParams struct {
	Ctx   context.Context
	Batch []wrtr.WriteRequest
}

type HandleBatchWant struct {
	Error error
	Check func(t *testing.T, batch []wrtr.WriteRequest)
	Mocks []*mok.Mock
}

func RunHandleBatchTest(t *testing.T, tc HandleBatchTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		handler, err := bhdlr.New(tc.Setup.Ctx, tc.Setup.NodeID, tc.Setup.Partition,
			tc.Setup.TxnlID, tc.Setup.Common, tc.Setup.Factory, tc.Setup.Opts...)
		assertfatal.EqualError(t, err, nil)

		err = handler.HandleBatch(tc.Params.Ctx, tc.Params.Batch)
		asserterror.EqualError(t, err, tc.Want.Error)
		if tc.Want.Check != nil {
			tc.Want.Check(t, tc.Params.Batch)
		}

		_ = handler.Close(tc.Params.Ctx)

		infomap := mok.CheckCalls(tc.Want.Mocks)
		asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
	})
}
