package client

import (
	"testing"

	"github.com/kapbit/repo-kafka-go/partition"
	"github.com/kapbit/repo-kafka-go/partition/common"
	rdr "github.com/kapbit/repo-kafka-go/partition/reader"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

type NewReaderTestCase struct {
	Name   string
	Setup  NewReaderSetup
	Params NewReaderParams
	Want   NewReaderWant
}

type NewReaderSetup struct {
	NodeID          string
	Common          common.Options
	AdminFactory    partition.KafkaAdminFactory
	ConsumerFactory rdr.KafkaConsumerFactory
	Opts            []partition.SetOption
}

type NewReaderParams struct {
	Partition int
}

type NewReaderWant struct {
	Check func(t *testing.T, c *partition.Client)
	Mocks []*mok.Mock
}

func RunNewReaderTest(t *testing.T, tc NewReaderTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		c, err := partition.NewClient(tc.Setup.NodeID,
			tc.Setup.AdminFactory,
			nil,
			tc.Setup.ConsumerFactory,
			tc.Setup.Common,
			tc.Setup.Opts...,
		)
		if err != nil {
			t.Fatalf("unexpected error during client creation: %v", err)
		}
		if tc.Want.Check != nil {
			tc.Want.Check(t, c)
		}
		asserterror.EqualDeep(t, mok.CheckCalls(tc.Want.Mocks), mok.EmptyInfomap)
	})
}
