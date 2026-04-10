package loadrecent

import (
	"testing"

	evs "github.com/kapbit/kapbit-go/event/store"
	repo "github.com/kapbit/repo-go"
	"github.com/kapbit/repo-kafka-go/test/integration/repository/fencing"
	"github.com/kapbit/repo-kafka-go/test/integration/repository/savevent"
)

var TestAllAfterChpt = func(t *testing.T, repository *repo.Repository) {
	tc := LoadRecentTestCase{
		Name: "LoadRecent should load all records after the checkpoint",
		Params: LoadRecentParams{
			Partition: 0,
			Count:     3,
		},
		Want: LoadRecentWant{
			Chpt:    -1,
			Records: makeAfterAllWantRecords(),
			Error:   nil,
		},
	}
	RunLoadRecentTest(t, repository, tc)
}

func makeAfterAllWantRecords() []RecentRecord {
	records := make([]RecentRecord, 1+len(savevent.FiveWorkflows))
	wantEvents := append(
		[]evs.EventRecord{fencing.ActiveWriterEventRecord},
		savevent.FiveWorkflows...,
	)
	for i, event := range wantEvents {
		records[i] = RecentRecord{
			Offset:     2 * int64(i),
			BeforeChpt: false,
			Record:     event,
		}
	}
	return records
}
