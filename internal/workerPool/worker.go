package workerpool

import (
	"context"
	"encoding/json"
	"log"
	"log/slog"
	"project/internal/models"
	"project/internal/router"

	"github.com/segmentio/kafka-go"
)

type WorkerPool struct {
	Context context.Context
	In      chan kafka.Message

	AmountWorkers int
	pool          []*Worker
	Router        *router.Router
	Logger        *slog.Logger
}

func NewWorkerPool(
	ctx context.Context,
	in chan kafka.Message,

	amountWorkers int,
	router *router.Router,
	logger *slog.Logger,

) *WorkerPool {
	return &WorkerPool{
		ctx,
		in,

		amountWorkers,
		[]*Worker{},
		router,
		logger,
	}
}

func (p *WorkerPool) Start() {
	for i := 0; i < p.AmountWorkers; i++ {
		worker := NewWorker(p.Context, p.In, p.Router, p.Logger)
		p.pool = append(p.pool, worker)
		go worker.Run()

	}
}

type Worker struct {
	ctx context.Context
	in  chan kafka.Message

	router *router.Router
	logger *slog.Logger
}

func NewWorker(ctx context.Context, in chan kafka.Message,
	router *router.Router, logger *slog.Logger,
) *Worker {
	return &Worker{ctx, in, router, logger}
}
func (w *Worker) Run() {

	for {
		select {
		case <-w.ctx.Done():

			log.Print("context cancelled")
			return
		case msg := <-w.in:
			var msgParsed models.Event
			if err := json.Unmarshal(msg.Value, &msgParsed); err == nil {
				ev := models.ProcessedEvent{
					Event:        msgParsed,
					KafkaMessage: msg,
				}

				w.router.Route(w.ctx, ev)
			} else {
				w.logger.Error(
					"failed to decode event",
					"event_id", msgParsed.EventID,
					"trace_id", msgParsed.TraceID,
					"partition", msg.Partition,
					"offset", msg.Offset,
					"error", err,
				)
				continue
			}
		}
	}
}
