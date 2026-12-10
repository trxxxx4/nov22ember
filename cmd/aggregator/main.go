package main

import (
	"context"
	"io"
	"log"
	"log/slog"
	"os"
	"os/signal"
	batcherpool "project/internal/batcherPool"
	"project/internal/consumer"
	"project/internal/coordinator"
	"project/internal/postgres"
	"project/internal/router"
	"project/internal/sink"
	workerpool "project/internal/workerPool"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	//
	if err := os.MkdirAll("logs", 0755); err != nil {
		log.Fatal(err)
	}
	logFile, err := os.OpenFile(
		"logs/aggregator.log",
		os.O_CREATE|os.O_APPEND|os.O_WRONLY,
		0644,
	)
	if err != nil {
		log.Panic(err)
	}
	defer logFile.Close()

	logger := slog.New(
		slog.NewJSONHandler(
			io.MultiWriter(os.Stdout, logFile),
			&slog.HandlerOptions{
				Level: slog.LevelInfo,
			},
		),
	)

	//
	reader := consumer.NewReader([]string{"localhost:9092"}, "events", "aggregator")
	coordinator := coordinator.NewCommitCoordinator(reader, logger)
	go coordinator.Run(ctx)
	consumer := consumer.NewConsumer(reader, coordinator)
	defer consumer.Close()
	consumerChan := make(chan kafka.Message, 1000)
	go consumer.Run(ctx, consumerChan)

	ctxPool, cancelPool := context.WithTimeout(
		ctx,
		time.Minute,
	)
	defer cancelPool()

	connect := os.Getenv("CONNECT")
	if connect == "" {
		log.Panic("not exist connect from .env")
	}

	pool, err := postgres.NewPool(ctxPool, connect, logger)
	if err != nil {
		if ctx.Err() != nil {
			logger.Info("application_startup_cancelled")
			return
		}

		logger.Error("database_initialization_failed", "error", err)
		return
	}
	defer pool.Close()

	sink := sink.NewPostgresSink(pool, logger)
	amountBatcher := 6
	interval := 5 * time.Second
	batchSize := 100
	amountWorkers := 6
	batcherPool := batcherpool.NewBatcherPool(ctx, amountBatcher, interval, batchSize, sink, 5, 500*time.Millisecond, 5*time.Second, logger, coordinator)
	router := router.NewRouter(batcherPool.Routes)

	workerpool := workerpool.NewWorkerPool(ctx, consumerChan, amountWorkers, router, logger)
	workerpool.Start()
	logger.Info("application_ready",
		"workers", amountWorkers,
		"batchers", amountBatcher,
		"batch_size", batchSize,
		"flush_interval", "5s",
		"kafka_topic", "events",
		"consumer_group", "aggregator",
	)
	<-ctx.Done()

}
