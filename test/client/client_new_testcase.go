package client

import (
	"context"
	"testing"

	"github.com/kapbit/repo-kafka-go/partition"
	"github.com/kapbit/repo-kafka-go/partition/common"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

type NewClientTestCase struct {
	Name  string
	Setup NewClientSetup
	Want  NewClientWant
}

type NewClientSetup struct {
	Ctx          context.Context
	NodeID       string
	Common       common.Options
	AdminFactory partition.KafkaAdminFactory
	Opts         []partition.SetOption
}

type NewClientWant struct {
	Error error
	Mocks []*mok.Mock
}

func RunNewClientTest(t *testing.T, tc NewClientTestCase) {
	t.Run(tc.Name, func(t *testing.T) {
		// NewClient currently doesn't take context, but discovery loop uses configured delays.
		_, err := partition.NewClient(tc.Setup.NodeID, tc.Setup.AdminFactory,
			nil,
			nil,
			tc.Setup.Common,
			tc.Setup.Opts...,
		)
		if tc.Want.Error != nil {
			asserterror.EqualError(t, err, tc.Want.Error)
		} else {
			asserterror.EqualError(t, err, nil)
		}
		asserterror.EqualDeep(t, mok.CheckCalls(tc.Want.Mocks), mok.EmptyInfomap)
	})
}
