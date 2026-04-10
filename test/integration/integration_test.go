//go:build integration

package integration

import (
	"testing"

	"github.com/kapbit/repo-go"
	"github.com/kapbit/repo-kafka-go/test/integration/repository/fencing"
	"github.com/kapbit/repo-kafka-go/test/integration/repository/loadrecent"
	"github.com/kapbit/repo-kafka-go/test/integration/repository/savechpt"
	"github.com/kapbit/repo-kafka-go/test/integration/repository/savevent"
	asserterror "github.com/ymz-ncnk/assert/error"
)

func TestRepositoryIntegration(t *testing.T) {
	repository := fencing.RunTest(t,
		func(t *testing.T, oldRepository *repo.Repository) {
			loadrecent.TestEmptyLog(t, oldRepository)
		})

	loadrecent.TestOneMsgLog(t, repository)

	savevent.TestSaveFiveWorkflowCreatedEvents(t, repository)
	loadrecent.TestAllAfterChpt(t, repository)

	savechpt.TestSaveChptThirdWorkflow(t, repository)
	loadrecent.TestMiddle(t, repository)
	loadrecent.TestMiddleAll(t, repository)

	savechpt.TestSaveChptLastWorkflow(t, repository)
	loadrecent.TestAllBeforeChpt(t, repository)

	err := repository.Close(t.Context())
	asserterror.EqualError(t, err, nil)
}
