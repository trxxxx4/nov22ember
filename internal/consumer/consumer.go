package consumer

import (
	"context"
	"project/internal/coordinator"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader      *kafka.Reader
	coordinator *coordinator.CommitCoordinator
}

func NewConsumer(
	reader *kafka.Reader,
	coordinator *coordinator.CommitCoordinator,
) *Consumer {
	return &Consumer{
		reader:      reader,
		coordinator: coordinator,
	}

}

func (c *Consumer) Run(
	ctx context.Context,
	out chan<- kafka.Message,
) error {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			return err
		}

		select {
		case out <- msg:

			c.coordinator.RegChan <- msg

		case <-ctx.Done():
			return ctx.Err()
		}

	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
