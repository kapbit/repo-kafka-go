package savevent

import (
	"testing"

	repo "github.com/kapbit/repo-go"
	asserterror "github.com/ymz-ncnk/assert/error"
)

func RunTest(t *testing.T, repository *repo.Repository, tc TestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		for i, param := range tc.Params {
			offset, err := repository.SaveEvent(t.Context(), param.Partition,
				param.Record)
			asserterror.Equal(t, offset, tc.Want[i].Offset)
			asserterror.Equal(t, err, tc.Want[i].Error)
		}
	})
}
