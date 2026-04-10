package loadrecent

import (
	"testing"

	evs "github.com/kapbit/kapbit-go/event/store"
	repo "github.com/kapbit/repo-go"
	"github.com/kapbit/repo-kafka-go/test/integration/repository/savevent"
)

var TestMiddle = func(t *testing.T, repository *repo.Repository) {
	tc := LoadRecentTestCase{
		Name: "LoadRecent should work when there is a checkpoint in the middle",
		Params: LoadRecentParams{
			Partition: 0,
			Count:     4,
		},
		Want: LoadRecentWant{
			Chpt:    14,
			Records: makeMiddleWantRecords(),
			Error:   nil,
		},
	}
	RunLoadRecentTest(t, repository, tc)
}

func makeMiddleWantRecords() []RecentRecord {
	records := []RecentRecord{
		{
			Offset:     6,
			BeforeChpt: true,
			Record: evs.EventRecord{
				Key:  savevent.FiveWorkflows[2].Key,
				Meta: savevent.FiveWorkflows[2].Meta,
			},
		},
		{
			Offset:     14,
			BeforeChpt: true,
			Record: evs.EventRecord{
				Key:  savevent.FiveWorkflows[6].Key,
				Meta: savevent.FiveWorkflows[6].Meta,
			},
		},
	}
	for i := 7; i < len(savevent.FiveWorkflows); i++ {
		records = append(records, RecentRecord{
			Offset:     2 + 2*int64(i),
			BeforeChpt: false,
			Record:     savevent.FiveWorkflows[i],
		})
	}
	return records
}
