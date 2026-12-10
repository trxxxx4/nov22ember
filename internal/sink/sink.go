package sink

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"project/internal/models"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresSink struct {
	pool   *pgxpool.Pool
	logger *slog.Logger
}

func NewPostgresSink(pool *pgxpool.Pool, logger *slog.Logger) *PostgresSink {
	return &PostgresSink{pool: pool, logger: logger}
}

func (s *PostgresSink) WriteBatch(
	ctx context.Context,
	batchID string,
	events []models.ProcessedEvent,
) error {
	if len(events) == 0 {
		return nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn(
				"begin transaction error", "error", err,
			)

		}
		return fmt.Errorf("begin transaction: %w", err)

	}
	defer tx.Rollback(ctx)

	query := `
        INSERT INTO events (
            event_id,
            trace_id,
            event_type,
            product_id,
            event_timestamp,
            quantity,
            new_stock
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (event_id) DO NOTHING
    `

	for _, event := range events {
		_, err := tx.Exec(
			ctx,
			query,
			event.Event.EventID,
			event.Event.TraceID,
			event.Event.EventType,
			event.Event.ProductID,
			event.Event.Timestamp,
			event.Event.Quantity,
			event.Event.NewStock,
		)
		//fmt.Println("sink otp")
		if err != nil {

			return fmt.Errorf(
				"insert event %s in batch %s: %w",
				event.Event.EventID,
				batchID,
				err,
			)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit batch %s: %w", batchID, err)
	}

	return nil
}

type Sink interface {
	WriteBatch(
		ctx context.Context,
		batchID string,
		events []models.ProcessedEvent,
	) error
}

type MockSink struct {
}

func (m *MockSink) WriteBatch(ctx context.Context,
	batchID string,
	events []models.ProcessedEvent,
) error {
	log.Print(len(events))
	return nil
}
