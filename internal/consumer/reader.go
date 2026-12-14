package consumer

import (
	"time"

	"github.com/segmentio/kafka-go"
)

func NewReader(
	brokers []string,
	topic string,
	groupID string,
) *kafka.Reader {
	config := kafka.ReaderConfig{
		Brokers:          brokers,
		Topic:            topic,
		GroupID:          groupID,
		MinBytes:         1,
		MaxBytes:         10 * 1024 * 1024,
		MaxWait:          500 * time.Millisecond,
		ReadBatchTimeout: 1 * time.Second,
	}

	return kafka.NewReader(config)

}
