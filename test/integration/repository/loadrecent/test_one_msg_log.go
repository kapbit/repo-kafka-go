package loadrecent

import (
	"testing"

	repo "github.com/kapbit/repo-go"
	"github.com/kapbit/repo-kafka-go/test/integration/repository/fencing"
)

var TestOneMsgLog = func(t *testing.T, repository *repo.Repository) {
	tc := LoadRecentTestCase{
		Name: "LoadRecent should work when there is only one msg",
		Params: LoadRecentParams{
			Partition: 0,
			Count:     3,
		},
		Want: LoadRecentWant{
			Chpt: -1,
			Records: []RecentRecord{
				{
					Offset:     0,
					BeforeChpt: false,
					Record:     fencing.ActiveWriterEventRecord,
				},
			},
			Error: nil,
		},
	}
	RunLoadRecentTest(t, repository, tc)
}
