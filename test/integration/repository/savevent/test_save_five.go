package savevent

import (
	"testing"

	repo "github.com/kapbit/repo-go"
)

var TestSaveFiveWorkflowCreatedEvents = func(t *testing.T, repository *repo.Repository) {
	params := make([]Param, len(FiveWorkflows))
	for i, event := range FiveWorkflows {
		params[i] = Param{Partition: 0, Record: event}
	}
	want := make([]Want, len(FiveWorkflows))
	for i := range FiveWorkflows {
		want[i] = Want{Offset: int64(2 * (i + 1)), Error: nil}
	}

	RunTest(t, repository, TestCase{
		Name:   "Should save 5 workflow created records",
		Params: params,
		Want:   want,
	})
}
