package savechpt

import (
	"testing"

	repo "github.com/kapbit/repo-go"
)

var TestSaveChptLastWorkflow = func(t *testing.T, repository *repo.Repository) {
	tc := TestCase{
		Name: "Should save checkpoint for the last workflow",
		Params: Params{
			Partition: 0,
			Chpt:      24,
		},
		Want: Want{
			Error: nil,
		},
	}
	RunTest(t, repository, tc)
}
