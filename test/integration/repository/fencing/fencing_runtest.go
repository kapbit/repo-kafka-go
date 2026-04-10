package fencing

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"testing"
	"time"

	"github.com/kapbit/kapbit-go/codes"
	"github.com/kapbit/repo-go"
	repokafka "github.com/kapbit/repo-kafka-go"
	asserterror "github.com/ymz-ncnk/assert/error"
	assertfatal "github.com/ymz-ncnk/assert/fatal"

	evs "github.com/kapbit/kapbit-go/event/store"
)

type Callback func(t *testing.T, oldRepository *repo.Repository)

var ActiveWriterEventRecord = evs.EventRecord{
	Key: "2",
	Meta: map[evs.MetaKey]string{
		evs.MetaKeyEventType: evs.EventTypeActiveWriter.Value(),
	},
}

func RunTest(t *testing.T, callback Callback) *repo.Repository {
	ctx := t.Context()

	oldRpository, err := makeRepository(ctx, "test-node-1")
	assertfatal.Equal(t, err, nil)
	assertfatal.Equal(t, ready(oldRpository), true)

	callback(t, oldRpository)

	repository, err := makeRepository(ctx, "test-node-2")
	assertfatal.Equal(t, err, nil)
	assertfatal.Equal(t, ready(repository), true)

	_, err = repository.SaveEvent(ctx, 0, ActiveWriterEventRecord)
	assertfatal.EqualError(t, err, nil)

	_, err = oldRpository.SaveEvent(ctx, 0, evs.EventRecord{
		Key: "1",
		Meta: map[evs.MetaKey]string{
			evs.MetaKeyEventType: evs.EventTypeActiveWriter.Value(),
		},
	})

	var perr *codes.PersistenceError
	ok := errors.As(err, &perr) && perr.Kind() == codes.PersistenceKindFenced
	asserterror.Equal(t, ok, true)

	return repository
}

func makeRepository(ctx context.Context, nodeID string) (
	*repo.Repository, error,
) {
	producerConfigMap := maps.Clone(repokafka.DefaultOptions().KafkaProducerConfigMap)
	producerConfigMap.SetKey("message.max.bytes", 1500)

	return repokafka.New(ctx,
		repokafka.WithNodeID(nodeID),
		repokafka.WithRepo(
			repo.WithLogger(slog.Default()),
		),
		repokafka.WithBootstrapServers("localhost:9092"),
	)
}

func ready(repository *repo.Repository) bool {
	for range 10 {
		if repository.Ready(0) {
			return true
		}
		time.Sleep(1 * time.Second)
	}
	return false
}
