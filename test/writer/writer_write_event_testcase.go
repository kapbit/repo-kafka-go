package writer

import (
	"context"
	"testing"
	"time"

	evs "github.com/kapbit/kapbit-go/event/store"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

type WriteEventTestCase struct {
	Name   string
	Setup  WriteEventSetup
	Params WriteEventParams
	Want   WriteEventWant
}

type WriteEventSetup struct {
	NodeID         string
	Common         common.Options
	PartitionCount int
	WorkerFactory  wrtr.WriteWorkerFactory
	Opts           []wrtr.SetOption
}

type WriteEventParams struct {
	Ctx              context.Context
	Timeout          time.Duration
	Partition        int
	Record           evs.EventRecord
	CloseBeforeWrite bool
}

type WriteEventWant struct {
	Offset   int64
	Error    error
	Mocks    []*mok.Mock
	WriterCh chan<- *wrtr.Writer
}

func RunWriteEventTest(t *testing.T, tc WriteEventTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		writer, err := wrtr.New(tc.Setup.NodeID, tc.Setup.Common, tc.Setup.PartitionCount,
			tc.Setup.WorkerFactory, tc.Setup.Opts...)
		asserterror.EqualError(t, err, nil)

		if tc.Want.WriterCh != nil {
			tc.Want.WriterCh <- writer
		}

		ctx := tc.Params.Ctx
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(t.Context(), tc.Params.Timeout)
			defer cancel()
		}

		if tc.Params.CloseBeforeWrite {
			_ = writer.Close(ctx)
		}

		offset, err := writer.WriteEvent(ctx, tc.Params.Partition, tc.Params.Record)
		asserterror.EqualError(t, err, tc.Want.Error)
		asserterror.Equal(t, offset, tc.Want.Offset)

		// Use a fresh context for Close to ensure it cleans up
		closeCtx, closeCancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer closeCancel()
		err = writer.Close(closeCtx)
		asserterror.EqualError(t, err, nil)

		infomap := mok.CheckCalls(tc.Want.Mocks)
		asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
	})
}
