package partition_test

import (
	"testing"

	utils "github.com/kapbit/repo-kafka-go/test/client"
)

func TestClient_PartitionCount(t *testing.T) {
	for _, tc := range []utils.PartitionCountTestCase{
		utils.CasePartitionCountSuccess(t),
		utils.CasePartitionCountMinimum(t),
		utils.CasePartitionCountRetrySuccess(t),
	} {
		utils.RunPartitionCountTest(t, tc)
	}
}

func TestClient(t *testing.T) {
	t.Run("NewWriter", func(t *testing.T) {
		utils.RunNewWriterTest(t, utils.CaseClientNewWriter(t))
	})

	t.Run("NewReader", func(t *testing.T) {
		utils.RunNewReaderTest(t, utils.CaseClientNewReader(t))
	})

	t.Run("NewClient", func(t *testing.T) {
		for _, tc := range []utils.NewClientTestCase{
			utils.CaseClientDiscoverPartitionsAdminError(t),
			utils.CaseClientDiscoverPartitionsMetadataError(t),
			utils.CaseClientMinPartitionCountTopicNotFound(t),
			utils.CaseClientMinPartitionCountZeroPartitions(t),
			utils.CaseClientMinPartitionCountKafkaError(t),
		} {
			utils.RunNewClientTest(t, tc)
		}
	})
}
