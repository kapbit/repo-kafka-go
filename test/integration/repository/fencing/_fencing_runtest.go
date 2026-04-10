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
	resimpl "github.com/kapbit/repo-go/logstore/impl/resolver"
	searimpl "github.com/kapbit/repo-go/logstore/impl/searcher"
	repokafka "github.com/kapbit/repo-kafka-go"
	wrtr "github.com/kapbit/repo-kafka-go/partition/writer"
	asserterror "github.com/ymz-ncnk/assert/error"
	assertfatal "github.com/ymz-ncnk/assert/fatal"

	evs "github.com/kapbit/kapbit-go/event/store"
	clnt "github.com/kapbit/repo-kafka-go/partition"
	"github.com/kapbit/repo-kafka-go/partition/common"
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

	oldRpository, err := makeRepository(ctx)
	assertfatal.Equal(t, err, nil)
	assertfatal.Equal(t, ready(oldRpository), true)

	callback(t, oldRpository)

	repository, err := makeRepository(ctx)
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
	ok := errors.As(err, &perr) && perr.Kind() == codes.PersistenceKindNoActiveWriter
	asserterror.Equal(t, ok, true)

	// ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	// defer cancel()
	// err = repository1.Close(ctx)
	// assertfatal.EqualError(t, err, nil)

	return repository
}

func makeRepository(ctx context.Context) (
	*repo.Repository, error,
) {
	// nopLogger        = slog.New(slog.NewTextHandler(io.Discard, nil))
	producerConfigMap := maps.Clone(wrtr.DefaultOptions().KafkaProducerConfigMap)
	producerConfigMap.SetKey("message.max.bytes", 1500)

	return repokafka.Make(ctx,
		repokafka.WithRepo(
			repo.WithRepository(
				repo.WithLogger(slog.Default()),
			),
			repo.WithSearcher(
				searimpl.WithLogger(slog.Default()),
			),
			repo.WithResolver(
				resimpl.WithLogger(slog.Default()),
			),
		),
		repokafka.WithClient(
			clnt.WithKafkaBootstrapServers("localhost:9092"),
			clnt.WithCommon(common.WithServiceBundle("test")),
			clnt.WithLogger(slog.Default()),
			clnt.WithWriter(
				wrtr.WithKafkaProducerConfigMap(producerConfigMap),
			),
		),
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
