package batcherpool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"project/internal/coordinator"
	"project/internal/models"
	"project/internal/sink"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type BatcherPool struct {
	context        context.Context
	pool           []*Batcher
	AmountBatchers int
	interval       time.Duration
	batchVolume    int
	Routes         []chan<- models.ProcessedEvent
	Sink           sink.Sink
	maxRetries     int
	initialDelay   time.Duration
	maxDelay       time.Duration
	logger         *slog.Logger
	coordinator    *coordinator.CommitCoordinator
}

func NewBatcherPool(ctx context.Context, amountBatchers int, interval time.Duration,
	batchVolume int, sink sink.Sink, retries int, initialDelay time.Duration,
	maxDelay time.Duration, logger *slog.Logger, coordinator *coordinator.CommitCoordinator) *BatcherPool {
	p := BatcherPool{
		context:        ctx,
		AmountBatchers: amountBatchers,
		interval:       interval,
		batchVolume:    batchVolume,
		Sink:           sink,
		maxRetries:     retries,
		initialDelay:   initialDelay,
		maxDelay:       maxDelay,
		logger:         logger,
		coordinator:    coordinator,
	}
	batcherPool := []*Batcher{}
	routes := []chan<- models.ProcessedEvent{}
	wg := new(sync.WaitGroup)
	defer wg.Done()
	for i := 0; i < amountBatchers; i++ {
		ch := make(chan models.ProcessedEvent, 1000)
		batcher := NewBatcher(ctx, ch, interval, batchVolume, sink, retries, initialDelay, maxDelay, logger, p.coordinator)
		go batcher.Run(wg)
		wg.Add(1)
		routes = append(routes, ch)
		batcherPool = append(batcherPool, batcher)
	}
	p.pool = batcherPool
	p.Routes = routes
	go func() {
		<-ctx.Done() // Ждем, пока контекст закроется
		for i := range p.Routes {
			close(p.Routes[i])
		} // Закрываем канал: новые задачи не принимаются
		wg.Wait() // Ждем, пока все воркеры доделают текущие задачи

	}()
	return &p

}

type Batcher struct {
	context      context.Context
	channel      <-chan models.ProcessedEvent
	interval     time.Duration
	batchVolume  int
	bucket       []models.ProcessedEvent
	Sink         sink.Sink
	maxRetries   int
	initialDelay time.Duration
	batchID      string
	maxDelay     time.Duration
	logger       *slog.Logger
	coordinator  *coordinator.CommitCoordinator
}

func NewBatcher(ctx context.Context, ch <-chan models.ProcessedEvent, interval time.Duration,
	batchVolume int, sink sink.Sink, retries int, initialDelay time.Duration,
	maxDelay time.Duration, logger *slog.Logger, coordinator *coordinator.CommitCoordinator,

) *Batcher {
	return &Batcher{
		context:      ctx,
		channel:      ch,
		interval:     interval,
		batchVolume:  batchVolume,
		Sink:         sink,
		maxRetries:   retries,
		initialDelay: initialDelay,
		maxDelay:     maxDelay,
		logger:       logger,
		coordinator:  coordinator,
	}
}
func (b *Batcher) Run(wg *sync.WaitGroup) {
	defer wg.Done()
	ticker := time.NewTicker(b.interval)
	defer ticker.Stop()

	for {
		select {
		case <-b.context.Done():
			b.logger.Info("context cancelled, flushing remaining events")
			// Используем отдельный контекст с таймаутом для graceful shutdown
			flushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := b.flush(flushCtx); err != nil {
				b.logger.Error("final flush failed on context cancel", "error", err)
			}
			cancel()
			return

		case <-ticker.C:
			if err := b.flush(b.context); err != nil {
				b.logger.Error("periodic flush failed", "error", err)
			}

		case event, ok := <-b.channel:
			if !ok {
				b.logger.Info("channel closed, flushing remaining events")
				if err := b.flush(b.context); err != nil {
					b.logger.Error("final flush failed on channel close", "error", err)
				}
				return
			}

			b.bucket = append(b.bucket, event)

			if len(b.bucket) >= b.batchVolume {
				if err := b.flush(b.context); err != nil {
					b.logger.Error("volume flush failed", "error", err)
				}
			}
		}
	}
}

func (b *Batcher) flush(ctx context.Context) error {

	if len(b.bucket) == 0 {
		return nil
	}

	if b.batchID == "" {
		b.batchID = uuid.NewString()
	}

	delay := b.initialDelay

	for attempt := 1; attempt <= b.maxRetries+1; attempt++ {
		err := b.Sink.WriteBatch(ctx, b.batchID, b.bucket)
		if errors.Is(err, context.Canceled) || errors.Is(err, pgx.ErrTxClosed) {
			return err // Не ретраим, если контекст отменен или пул закрыт
		}
		if err == nil {
			// 1. Подтверждаем сообщения брокеру после успешной записи в БД
			for _, v := range b.bucket {
				b.coordinator.AckChan <- v.KafkaMessage
			}

			b.logger.Info(
				"batch delivered",
				"batch_id", b.batchID,
				"events_count", len(b.bucket),
				"attempt", attempt,
			)

			// 2. Обнуляем ссылки для GC и очищаем бакет
			clear(b.bucket)
			b.bucket = b.bucket[:0]
			b.batchID = ""
			return nil
		}

		b.logger.Error(
			"batch delivery failed",
			"batch_id", b.batchID,
			"events_count", len(b.bucket),
			"attempt", attempt,
			"error", err,
		)

		if attempt > b.maxRetries {
			return fmt.Errorf(
				"batch %s delivery failed after %d attempts: %w",
				b.batchID,
				attempt,
				err,
			)
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}

		delay *= 2
		if delay > b.maxDelay {
			delay = b.maxDelay
		}
	}

	return nil
}
