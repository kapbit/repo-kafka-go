package loadrecent

import (
	"testing"

	repo "github.com/kapbit/repo-go"
)

var TestEmptyLog = func(t *testing.T, repository *repo.Repository) {
	tc := LoadRecentTestCase{
		Name: "LoadRecent should work when there is no data",
		Params: LoadRecentParams{
			Partition: 0,
			Count:     3,
		},
		Want: LoadRecentWant{
			Chpt:    -1,
			Records: []RecentRecord{},
			Error:   nil,
		},
	}
	RunLoadRecentTest(t, repository, tc)
}
