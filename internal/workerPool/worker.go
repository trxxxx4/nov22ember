package workerpool

import (
	"encoding/json"
	"log/slog"
	"project/internal/models"
	"project/internal/router"
	"sync"

	"github.com/segmentio/kafka-go"
)

type WorkerPool struct {
	In chan kafka.Message

	AmountWorkers int
	pool          []*Worker
	Router        *router.Router
	Logger        *slog.Logger
}

func NewWorkerPool(

	in chan kafka.Message,

	amountWorkers int,
	router *router.Router,
	logger *slog.Logger,

) *WorkerPool {
	return &WorkerPool{

		in,

		amountWorkers,
		[]*Worker{},
		router,
		logger,
	}
}

func (p *WorkerPool) Start() {
	wg := &sync.WaitGroup{}
	for i := 0; i < p.AmountWorkers; i++ {
		worker := NewWorker(p.In, p.Router, p.Logger)
		p.pool = append(p.pool, worker)
		wg.Add(1)
		go worker.Run(wg)

	}
	go func() {
		wg.Wait()
		p.Router.CloseChans()
	}()
}

type Worker struct {
	in chan kafka.Message

	router *router.Router
	logger *slog.Logger
}

func NewWorker(in chan kafka.Message,
	router *router.Router, logger *slog.Logger,
) *Worker {
	return &Worker{in, router, logger}
}
func (w *Worker) Run(wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		msg, ok := <-w.in
		if ok {
			var msgParsed models.Event
			if err := json.Unmarshal(msg.Value, &msgParsed); err == nil {
				ev := models.ProcessedEvent{
					Event:        msgParsed,
					KafkaMessage: msg,
				}

				w.router.Route(ev)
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
		} else {
			w.logger.Info("worker is over")
			return
		}

	}
}
