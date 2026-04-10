package savechpt

import (
	"testing"

	repo "github.com/kapbit/repo-go"
)

var TestSaveChptThirdWorkflow = func(t *testing.T, repository *repo.Repository) {
	tc := TestCase{
		Name: "Should save checkpoint for 3-d workflow",
		Params: Params{
			Partition: 0,
			Chpt:      14,
		},
		Want: Want{
			Error: nil,
		},
	}
	RunTest(t, repository, tc)
}
