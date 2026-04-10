package savechpt

type TestCase struct {
	Name   string
	Params Params
	Want   Want
}

type Params struct {
	Partition int
	Chpt      int64
}

type Want struct {
	Error error
}
