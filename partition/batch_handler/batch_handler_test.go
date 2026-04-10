package batchhandler_test

import (
	"testing"

	utils "github.com/kapbit/repo-kafka-go/test/batch_handler"
)

func TestBatchHandler_New(t *testing.T) {
	for _, tc := range []utils.NewTestCase{
		utils.CaseNewRetries(t),
	} {
		utils.RunNewTest(t, tc)
	}
}

func TestBatchHandler_HandleBatch(t *testing.T) {
	for _, tc := range []utils.HandleBatchTestCase{
		utils.HandleBatchSuccess(t),
		utils.HandleBatchBeginTxnError(t),
		utils.HandleBatchProduceError(t),
		utils.HandleBatchCommitTxnError(t),
		utils.HandleBatchCtxCanceled(t),
		utils.HandleBatchFencing(t),
		utils.HandleBatchResultError(t),
		utils.HandleBatchFatalError(t),
		utils.HandleBatchNonFatalError(t),
		utils.HandleBatchStaleEvent(t),
		utils.HandleBatchUnknownEvent(t),
	} {
		utils.RunHandleBatchTest(t, tc)
	}
}

func TestBatchHandler_Close(t *testing.T) {
	for _, tc := range []utils.CloseTestCase{
		utils.CaseCloseSuccess(t),
		utils.CaseCloseWithActiveTxn(t),
		utils.CaseCloseWithFlushError(t),
	} {
		utils.RunCloseTest(t, tc)
	}
}
