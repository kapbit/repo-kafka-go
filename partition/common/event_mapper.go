package common

import (
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	evs "github.com/kapbit/kapbit-go/event/store"
)

type EventMapper struct{}

func (m EventMapper) ToKafka(event evs.EventRecord) (
	kafkaMsg *kafka.Message,
) {
	kafkaMsg = &kafka.Message{
		Key:   []byte(event.Key),
		Value: event.Payload,
	}
	for k, v := range event.Meta {
		kafkaMsg.Headers = append(kafkaMsg.Headers, kafka.Header{
			Key:   string(k),
			Value: []byte(v),
		})
	}
	return
}

func (m EventMapper) FromKafka(kafkaMsg *kafka.Message) (
	event evs.EventRecord, err error,
) {
	meta := make(map[evs.MetaKey]string)
	for _, h := range kafkaMsg.Headers {
		meta[evs.MetaKey(h.Key)] = string(h.Value)
	}
	event = evs.EventRecord{
		Key:     string(kafkaMsg.Key),
		Meta:    meta,
		Payload: kafkaMsg.Value,
	}
	return
}

func (m EventMapper) FromKafkaOnlyID(kafkaMsg *kafka.Message) (
	event evs.EventRecord,
) {
	event = evs.EventRecord{
		Key: string(kafkaMsg.Key),
	}
	return
}

func (m EventMapper) FromKafkaOnlyType(kafkaMsg *kafka.Message) (
	event evs.EventRecord,
) {
	event = evs.EventRecord{
		Meta: map[evs.MetaKey]string{},
	}
	event.Meta[evs.MetaKeyEventType], _ = m.kafkaEventType(kafkaMsg)
	return
}

func (m EventMapper) kafkaEventType(kafkaMsg *kafka.Message) (t string, pst bool) {
	for _, h := range kafkaMsg.Headers {
		if h.Key == string(evs.MetaKeyEventType) {
			return string(h.Value), true
		}
	}
	return "", false
}
