package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"project/internal/models"
	"project/internal/producer"
	"sync"
	"time"

	"github.com/google/uuid"
)

var products []string = []string{
	"iphone-17",
	"macbook",
	"ipad",
	"airpods",
	"apple-watch",
}

var choises []Choise = []Choise{
	{models.ProductView, 0.6},
	{models.AddToCart, 0.2},
	{models.Purchase, 0.1},
	{models.StockUpdated, 0.1},
}

func run(wp *WeightedPicker, wg *sync.WaitGroup, p *producer.Producer) {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	eventType := wp.Pick()

	event := models.Event{
		EventID:   uuid.New().String(),
		TraceID:   uuid.New().String(),
		EventType: eventType,
		ProductID: products[rand.IntN(len(products))],
		Timestamp: time.Now().UTC(),
		Quantity:  AddQuanity(eventType),
		NewStock:  AddStockApdate(eventType),
	}
	if err := p.Publish(ctx, event); err != nil {
		log.Fatal("marshal error", err)
	}
	wg.Done()

}

func main() {
	duration := flag.Float64("duration", 1, "duration in seconds")
	rps := flag.Float64("rps", 1, "requests per second")
	flag.Parse()

	if *duration <= 0 || *rps <= 0 {
		log.Fatal("duration and rps must be positive")
	}

	weightPicker, err := NewWeightedPicker(choises)
	if err != nil {
		log.Fatal(err)
	}

	address := os.Getenv("ADDRESS")
	if address == "" {
		log.Fatal("address from .env is not provided")
	}
	topic := os.Getenv("TOPIC")
	if topic == "" {
		log.Fatal("topic from .env is not provided")
	}
	p := producer.NewProducer(address, topic)
	defer p.Close()

	interval := time.Duration(float64(time.Second) / *rps)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	timeout := time.Duration(*duration * float64(time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	iterations := 0
	wg := sync.WaitGroup{}

cycle:
	for {
		select {
		case <-ctx.Done():
			break cycle
		case <-ticker.C:
			iterations++
			wg.Add(1)
			go run(weightPicker, &wg, p)

		}
	}

	wg.Wait()
	fmt.Println("Total events:", iterations)

}
