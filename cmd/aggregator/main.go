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
	ctxSyscall, cancelSyscall := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancelSyscall()
	ctx, cancel := context.WithCancel(context.Background())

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

	address := os.Getenv("ADDRESS")
	if address == "" {
		log.Fatal("address from .env is not provided")
	}
	topic := os.Getenv("TOPIC")
	if topic == "" {
		log.Fatal("topic from .env is not provided")
	}
	groupID := os.Getenv("GROUPID")
	if groupID == "" {
		log.Fatal("groupID from .env is not provided")
	}

	//
	reader := consumer.NewReader([]string{address}, topic, groupID)
	coordinator := coordinator.NewCommitCoordinator(reader, logger)
	go coordinator.Run(ctx, cancel)
	consumer := consumer.NewConsumer(reader, coordinator, logger)
	defer consumer.Close()
	consumerChan := make(chan kafka.Message, 1000)
	go consumer.Run(ctxSyscall, consumerChan)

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
	//workerPoolIsClosed := make(chan struct{})
	batcherPool := batcherpool.NewBatcherPool(ctx, amountBatcher, interval, batchSize, sink,
		5, 500*time.Millisecond, 5*time.Second, logger, coordinator)

	router := router.NewRouter(batcherPool.Routes, logger)

	workerpool := workerpool.NewWorkerPool(consumerChan, amountWorkers, router, logger)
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
