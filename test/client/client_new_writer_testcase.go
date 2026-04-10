package client

import (
	"testing"

	"github.com/kapbit/repo-kafka-go/partition"
	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

type NewWriterTestCase struct {
	Name  string
	Setup NewWriterSetup
	Want  NewWriterWant
}

type NewWriterSetup struct {
	NodeID             string
	Common             common.Options
	AdminFactory       partition.KafkaAdminFactory
	WriteWorkerFactory wrtr.WriteWorkerFactory
	Opts               []partition.SetOption
}

type NewWriterWant struct {
	Check func(t *testing.T, c *partition.Client)
	Mocks []*mok.Mock
}

func RunNewWriterTest(t *testing.T, tc NewWriterTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		c, err := partition.NewClient(tc.Setup.NodeID,
			tc.Setup.AdminFactory,
			tc.Setup.WriteWorkerFactory,
			nil,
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
