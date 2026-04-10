package reader

import (
	"log/slog"
	"testing"

	"github.com/kapbit/repo-go/logstore"
	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"
	asserterror "github.com/ymz-ncnk/assert/error"
	assertfatal "github.com/ymz-ncnk/assert/fatal"
)

type EndOffsetTestCase struct {
	Name   string
	Setup  EndOffsetSetup
	Params EndOffsetParams
	Want   EndOffsetWant
}

type EndOffsetSetup struct {
	Logger    *slog.Logger
	NodeID    string
	Common    common.Options
	Partition int
	Factory   rdr.KafkaConsumerFactory
	Opts      []rdr.SetOption
}

type EndOffsetParams struct {
	LogType logstore.LogType
}

type EndOffsetWant struct {
	Offset int64
	Error  error
}

func RunEndOffsetTest(t *testing.T, tc EndOffsetTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		r, err := rdr.New(tc.Setup.NodeID, tc.Setup.Partition, tc.Setup.Common,
			tc.Setup.Factory, tc.Setup.Opts...)
		assertfatal.EqualError(t, err, nil)

		offset, err := r.EndOffset(t.Context(), tc.Params.LogType)
		asserterror.EqualError(t, err, tc.Want.Error)
		asserterror.Equal(t, offset, tc.Want.Offset)
	})
}
