package client

import (
	"testing"

	"github.com/kapbit/repo-kafka-go/partition"
	"github.com/kapbit/repo-kafka-go/partition/common"
	asserterror "github.com/ymz-ncnk/assert/error"
	assertfatal "github.com/ymz-ncnk/assert/fatal"
)

type PartitionCountTestCase struct {
	Name  string
	Setup PartitionCountSetup
	Want  PartitionCountWant
}

type PartitionCountSetup struct {
	AdminFactory partition.KafkaAdminFactory
	NodeID       string
	Common       common.Options
	Opts         []partition.SetOption
}

type PartitionCountWant struct {
	Count int
}

func RunPartitionCountTest(t *testing.T, tc PartitionCountTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		client, err := partition.NewClient(tc.Setup.NodeID, tc.Setup.AdminFactory,
			nil,
			nil,
			tc.Setup.Common,
			tc.Setup.Opts...,
		)
		assertfatal.EqualError(t, err, nil)

		count := client.PartitionCount()
		asserterror.Equal(t, count, tc.Want.Count)
	})
}
