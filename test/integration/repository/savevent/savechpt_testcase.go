package savevent

import evs "github.com/kapbit/kapbit-go/event/store"

type TestCase struct {
	Name   string
	Params []Param
	Want   []Want
}

type Param struct {
	Partition int
	Record    evs.EventRecord
}

type Want struct {
	Offset int64
	Error  error
}
