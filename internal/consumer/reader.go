package consumer

import "github.com/segmentio/kafka-go"

func NewReader(
	brokers []string,
	topic string,
	groupID string,
) *kafka.Reader {
	config := kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  groupID,
		MinBytes: 1,
		MaxBytes: 10 * 1024 * 1024,
	}

	return kafka.NewReader(config)

}
