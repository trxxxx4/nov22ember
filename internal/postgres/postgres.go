package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func NewPool(
	ctx context.Context,
	connString string, logger *slog.Logger,
) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		logger.Error("pgx pool create error", "error", err)
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}

	delay := time.Second
	maxDelay := 10 * time.Second
	attempt := 1
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := pool.Ping(pingCtx)
		cancel()

		if err == nil {
			logger.Info("pgx pool pinged succesfully")
			return pool, nil
		}

		logger.Warn("postgres_connection_failed",
			"attempt", attempt,
			"retry_in", delay/time.Second,
			"error", err,
		)
		timer := time.NewTimer(delay)

		select {
		case <-ctx.Done():
			timer.Stop()
			pool.Close()
			logger.Warn("postgres is unavailable: %w",
				"last ping", err,
			)
			return nil, fmt.Errorf(
				"postgres is unavailable: %w (last ping: %v)",
				ctx.Err(),
				err,
			)

		case <-timer.C:
		}

		delay *= 2
		attempt += 1
		if delay > maxDelay {
			delay = maxDelay
		}
	}
}
