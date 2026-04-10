package reader_test

import (
	"testing"

	utils "github.com/kapbit/repo-kafka-go/test/reader"
)

func TestReader_New(t *testing.T) {
	for _, tc := range []utils.NewTestCase{
		utils.CaseNewError(t),
		utils.CaseOptionsInvalidPollTimeout(t),
		utils.CaseOptionsInvalidQueryTimeout(t),
	} {
		utils.RunNewTest(t, tc)
	}
}

func TestReader_EventsRange(t *testing.T) {
	for _, tc := range []utils.EventsRangeTestCase{
		utils.CaseEventsRangeSuccess(t),
		utils.CaseEventsRangeAssignError(t),
		utils.CaseEventsRangeContextCanceled(t),
		utils.CaseEventsRangeHandlerError(t),
		utils.CaseEventsRangeHandlerStop(t),
		utils.CaseEventsRangeIgnorableKafkaError(t),
		utils.CaseEventsRangeTransportError(t),
		utils.CaseEventsRangeEmptyRange(t),
		utils.CaseUnassignError(t),
		utils.CaseEventsRangeToMinusOne(t),
	} {
		utils.RunEventsRangeTest(t, tc)
	}
}

func TestReader_CheckpointsRange(t *testing.T) {
	for _, tc := range []utils.CheckpointRangeTestCase{
		utils.CaseCheckpointsRangeSuccess(t),
		utils.CaseCheckpointsRangeDecodeError(t),
		utils.CaseCheckpointsRangeEmptyRange(t),
	} {
		utils.RunCheckpointsRangeTest(t, tc)
	}
}

func TestReader_EndOffset(t *testing.T) {
	for _, tc := range []utils.EndOffsetTestCase{
		utils.CaseEndOffsetSuccess(t),
		utils.CaseEndOffsetEmptyTopic(t),
		utils.CaseEndOffsetQueryError(t),
		utils.CaseEndOffsetCheckpoint(t),
	} {
		utils.RunEndOffsetTest(t, tc)
	}
}

func TestReader_Close(t *testing.T) {
	for _, tc := range []utils.CloseTestCase{
		utils.CaseCloseSuccess(t),
		utils.CaseCloseError(t),
	} {
		utils.RunCloseTest(t, tc)
	}
}
