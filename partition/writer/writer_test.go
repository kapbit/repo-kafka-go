package writer_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	evs "github.com/kapbit/kapbit-go/event/store"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	"github.com/kapbit/repo-kafka-go/test/writer"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

func TestWriter_New(t *testing.T) {
	for _, tc := range []writer.NewTestCase{
		writer.CaseNewCreateWorkerError(),
	} {
		writer.RunNewTest(t, tc)
	}
}

func TestWriter_Ready(t *testing.T) {
	for _, tc := range []writer.ReadyTestCase{
		writer.CaseReadySuccess(),
		writer.CaseReadyWorkerError(),
		writer.CaseReadyInvalidPartition(),
	} {
		writer.RunReadyTest(t, tc)
	}
}

func TestWriter_WriteEvent(t *testing.T) {
	for _, tc := range []writer.WriteEventTestCase{
		writer.CaseWriteEventSuccess(t),
		writer.CaseWriteEventWorkerError(t),
		writer.CaseWriteEventInvalidPartition(t),
		writer.CaseWriteEventBackpressure(t),
		writer.CaseWriteEventContextCanceled(t),
		writer.CaseWriteEventWriterClosed(t),
		writer.CaseWriteEventWorkerNotReady(t),
		writer.CaseWriteEventEnqueueContextCanceled(t),
		writer.CaseWriteEventEnqueueWriterClosed(t, make(chan *wrtr.Writer, 1)),
		writer.CaseWriteEventEnqueueSuccess(t),
	} {
		writer.RunWriteEventTest(t, tc)
	}
}

func TestWriter_ReportThrottling(t *testing.T) {
	var (
		wf        = mocks.NewWorkerFactoryMock()
		w0        = mocks.NewWorkerMock()
		workerErr = fmt.Errorf("worker error")
	)

	wf.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w0, nil
		},
	)
	w0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			wg.Done()
		},
	).RegisterErr(
		func() error {
			return workerErr
		},
	).RegisterErr(
		func() error {
			return workerErr
		},
	)

	writer, err := wrtr.New("node-0", common.DefaultOptions(), 1, wf, wrtr.WithLogger(test.NopLogger))
	asserterror.EqualError(t, err, nil)

	// Call WriteEvent twice to trigger throttling in reportWorkerNotReady
	_, err = writer.WriteEvent(t.Context(), 0, evs.EventRecord{})
	asserterror.EqualError(t, err, workerErr)

	_, err = writer.WriteEvent(t.Context(), 0, evs.EventRecord{})
	asserterror.EqualError(t, err, workerErr)

	_ = writer.Close(t.Context())

	infomap := mok.CheckCalls([]*mok.Mock{wf.Mock, w0.Mock})
	asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
}

func TestWriter_WriteCheckpoint(t *testing.T) {
	for _, tc := range []writer.WriteCheckpointTestCase{
		writer.CaseWriteCheckpointSuccess(t),
	} {
		writer.RunWriteCheckpointTest(t, tc)
	}
}

func TestWriter_Close(t *testing.T) {
	for _, tc := range []writer.CloseTestCase{
		writer.CaseCloseSuccess(t),
		writer.CaseCloseTimeout(t),
	} {
		writer.RunCloseTest(t, tc)
	}
}
