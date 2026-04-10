package loadrecent

import (
	"testing"

	evs "github.com/kapbit/kapbit-go/event/store"
	repo "github.com/kapbit/repo-go"
	"github.com/kapbit/repo-kafka-go/test/integration/repository/savevent"
)

var TestMiddleAll = func(t *testing.T, repository *repo.Repository) {
	tc := LoadRecentTestCase{
		Name: "LoadRecent should load all workflows",
		Params: LoadRecentParams{
			Partition: 0,
			Count:     100,
		},
		Want: LoadRecentWant{
			Chpt:    14,
			Records: makeMiddleAllWantRecords(),
			Error:   nil,
		},
	}
	RunLoadRecentTest(t, repository, tc)
}

func makeMiddleAllWantRecords() []RecentRecord {
	records := []RecentRecord{
		{
			Offset:     2,
			BeforeChpt: true,
			Record: evs.EventRecord{
				Key:  savevent.FiveWorkflows[0].Key,
				Meta: savevent.FiveWorkflows[0].Meta,
			},
		},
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
