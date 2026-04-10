package writer

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/kapbit/repo-kafka-go/partition/common"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	"github.com/kapbit/repo-kafka-go/test"
	"github.com/kapbit/repo-kafka-go/test/mocks"
	asserterror "github.com/ymz-ncnk/assert/error"
	"github.com/ymz-ncnk/mok"
)

func CaseWriteCheckpointSuccess(t *testing.T) WriteCheckpointTestCase {
	name := "Should successfully write checkpoint"

	var (
		expectedChpt = int64(300)
		wf           = mocks.NewWorkerFactoryMock()
		w0           = mocks.NewWorkerMock()
		w1           = mocks.NewWorkerMock()
	)

	wf.RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w0, nil
		},
	).RegisterCreate(
		func(nodeID string, partition int) (wrtr.WriteWorker, error) {
			return w1, nil
		},
	)

	reqCh := make(chan wrtr.WriteRequest, 1)
	w0.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			wg.Done()
		},
	)
	w1.RegisterRun(
		func(ctx context.Context, wg *sync.WaitGroup) {
			defer wg.Done()
			select {
			case <-ctx.Done():
				return
			case req := <-reqCh:
				asserterror.Equal(t, req.Kind, wrtr.OpKindCheckpoint)
				asserterror.EqualDeep(t, req.Data, expectedChpt)
				req.ResultCh <- wrtr.WriteResult{}
			}
		},
	).RegisterRequestCh(
		func() chan<- wrtr.WriteRequest {
			return reqCh
		},
	).RegisterErr(
		func() error {
			return nil
		},
	)

	return WriteCheckpointTestCase{
		Name: name,
		Setup: WriteCheckpointSetup{
			NodeID:         "node-0",
			Common:         common.DefaultOptions(),
			PartitionCount: 2,
			WorkerFactory:  wf,
			Opts: []wrtr.SetOption{
				wrtr.WithLogger(test.NopLogger),
			},
		},
		Params: WriteCheckpointParams{
			Timeout:   time.Second,
			Partition: 1,
			Chpt:      expectedChpt,
		},
		Want: WriteCheckpointWant{
			Error: nil,
			Mocks: []*mok.Mock{wf.Mock, w0.Mock, w1.Mock},
		},
	}
}
