package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"project/internal/coordinator"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader      *kafka.Reader
	coordinator *coordinator.CommitCoordinator
	logger      *slog.Logger
}

func NewConsumer(
	reader *kafka.Reader,
	coordinator *coordinator.CommitCoordinator,
	logger *slog.Logger,
) *Consumer {
	return &Consumer{
		reader:      reader,
		coordinator: coordinator,
		logger:      logger,
	}

}

func (c *Consumer) Run(
	ctx context.Context,
	out chan<- kafka.Message,
) error {
	defer close(out)
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				c.logger.Info("consumer stopped")
				return nil
			}

			return fmt.Errorf("fetch message: %w", err)
		}

		// Сначала регистрируем сообщение.

		// Только потом передаём его воркерам.
		select {
		case c.coordinator.RegChan <- msg:
			out <- msg
		case <-ctx.Done():
			c.logger.Info("consumer stopped")
			return nil
		}
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
