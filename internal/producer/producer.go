package producer

import (
	"context"
	"encoding/json"
	model "project/internal/models"

	"github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafka.Writer
}

func NewProducer(addr, topic string) *Producer {
	return &Producer{

		writer: &kafka.Writer{
			Addr:     kafka.TCP(addr),
			Topic:    topic,
			Balancer: &kafka.Hash{},
		},
	}
}

func (p *Producer) Publish(
	ctx context.Context,
	event model.Event,
) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	message := kafka.Message{
		Value: data,
		Key:   []byte(event.ProductID),
	}
	if err = p.writer.WriteMessages(ctx, message); err != nil {
		return err
	}

	return nil
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
