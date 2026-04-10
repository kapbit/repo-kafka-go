package loadrecent

import (
	"testing"

	evs "github.com/kapbit/kapbit-go/event/store"
	repo "github.com/kapbit/repo-go"
	asserterror "github.com/ymz-ncnk/assert/error"
)

func RunLoadRecentTest(t *testing.T, repository *repo.Repository,
	tc LoadRecentTestCase,
) {
	t.Run(tc.Name, func(t *testing.T) {
		var i, j int
		err := repository.LoadRecent(t.Context(), tc.Params.Partition,
			func(record evs.EventRecord) (bool, error) {
				// TODO Should also return an error or the record here should 100% has
				// MetaKeyEventType.
				if record.Meta[evs.MetaKeyEventType] == evs.EventTypeWorkflowCreated.Value() {
					j++
					return j >= tc.Params.Count, nil
				}
				return false, nil
			},
			func(chpt int64) error {
				asserterror.Equal(t, chpt, tc.Want.Chpt)
				return nil
			},
			func(offset int64, beforeChpt bool, record evs.EventRecord) error {
				if i > len(tc.Want.Records) {
					t.Errorf("too many records: %d, want %d", i+1, len(tc.Want.Records))
				} else {
					asserterror.Equal(t, offset, tc.Want.Records[i].Offset)
					asserterror.Equal(t, beforeChpt, tc.Want.Records[i].BeforeChpt)
					asserterror.EqualDeep(t, record, tc.Want.Records[i].Record)
				}
				i++
				return nil
			})
		asserterror.Equal(t, err, tc.Want.Error)
		asserterror.Equal(t, i, len(tc.Want.Records))
	})
}
