package reader

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/kapbit/repo-go/logstore"
	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"
	asserterror "github.com/ymz-ncnk/assert/error"
	assertfatal "github.com/ymz-ncnk/assert/fatal"
	"github.com/ymz-ncnk/mok"
)

type EventsRangeTestCase struct {
	Name   string
	Setup  EventsRangeSetup
	Params EventsRangeParams
	Want   EventsRangeWant
}

type EventsRangeSetup struct {
	Logger    *slog.Logger
	NodeID    string
	Common    common.Options
	Partition int
	Factory   rdr.KafkaConsumerFactory
	Opts      []rdr.SetOption
}

type EventsRangeParams struct {
	Timeout  time.Duration
	From     int64
	To       int64
	Callback logstore.LoadEventCallback
}

type EventsRangeWant struct {
	Error error
	Check func(t *testing.T)
	Mocks []*mok.Mock
}

func RunEventsRangeTest(t *testing.T, tc EventsRangeTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		r, err := rdr.New(tc.Setup.NodeID, tc.Setup.Partition, tc.Setup.Common,
			tc.Setup.Factory, tc.Setup.Opts...)
		assertfatal.EqualError(t, err, nil)

		ctx, cancel := context.WithTimeout(t.Context(), tc.Params.Timeout)
		defer cancel()
		err = r.EventsRange(ctx, tc.Params.From, tc.Params.To, tc.Params.Callback)
		assertfatal.EqualError(t, err, tc.Want.Error)

		if tc.Want.Check != nil {
			tc.Want.Check(t)
		}
		infomap := mok.CheckCalls(tc.Want.Mocks)
		asserterror.EqualDeep(t, infomap, mok.EmptyInfomap)
	})
}
