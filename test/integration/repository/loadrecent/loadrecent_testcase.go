package loadrecent

import evs "github.com/kapbit/kapbit-go/event/store"

type LoadRecentTestCase struct {
	Name   string
	Params LoadRecentParams
	Want   LoadRecentWant
}

type LoadRecentParams struct {
	Partition int
	Count     int
}

type LoadRecentWant struct {
	Chpt    int64
	Records []RecentRecord
	Error   error
}

type RecentRecord struct {
	Offset     int64
	BeforeChpt bool
	Record     evs.EventRecord
}
