package writeworker_test

import (
	"testing"

	utils "github.com/kapbit/repo-kafka-go/test/write_worker"
)

func TestWorker_Run(t *testing.T) {
	for _, tc := range []utils.RunTestCase{
		utils.CaseRunSuccess(t),
		utils.CaseRunBatchError(t),
		utils.CaseRunMakeWriterError(t),
		utils.CaseRunRecreationDrain(t),
		utils.CaseRunConfigError(t),
		utils.CaseRunFencedError(t),
		utils.CaseRunHandlerCloseError(t),
		utils.CaseRunRecovery(t),
		utils.CaseRunConfigErrorStrings(t),
	} {
		utils.RunTest(t, tc)
	}
}
