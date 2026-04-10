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

type NewTestCase struct {
	Name   string
	Params NewParams
	Want   NewWant
}

type NewParams struct {
	Ctx       context.Context
	NodeID    string
	Partition int
	TxnlID    string
	Common    common.Options
	Factory   bhdlr.KafkaProducerFactory
	Opts      []bhdlr.SetOption
}

type NewWant struct {
	Error     error
	CallCount int
	Mocks     []*mok.Mock
}

func RunNewTest(t *testing.T, tc NewTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		handler, err := bhdlr.New(tc.Params.Ctx, tc.Params.NodeID, tc.Params.Partition,
			tc.Params.TxnlID, tc.Params.Common, tc.Params.Factory, tc.Params.Opts...)
		asserterror.EqualError(t, err, tc.Want.Error)

		if err == nil {
			err = handler.Close(t.Context())
			assertfatal.EqualError(t, err, nil)
		}

		infomap := mok.CheckCalls(tc.Want.Mocks)
		asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
	})
}
