package savechpt

import (
	"testing"

	repo "github.com/kapbit/repo-go"
	asserterror "github.com/ymz-ncnk/assert/error"
)

func RunTest(t *testing.T, repository *repo.Repository, tc TestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		err := repository.SaveCheckpoint(t.Context(), tc.Params.Partition,
			tc.Params.Chpt)
		asserterror.EqualError(t, err, nil)
	})
}
